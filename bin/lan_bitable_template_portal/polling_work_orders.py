# -*- coding: utf-8 -*-
from __future__ import annotations

import base64
import copy
import datetime as dt
import hashlib
import hmac
import io
import json
import math
import os
import re
import secrets
import shutil
import tempfile
import threading
import time
import uuid
import zipfile
import zlib
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import quote, urlsplit

from upload_event_module.utils import get_data_file_path
from .polling_work_order_relay import public_link_with_configured_port

from .portal_service import (
    BUILDING_OPEN_ID_MAP,
    PortalConflictError,
    PortalError,
    PortalNotFoundError,
)


POLLING_SOP_NAMESPACE = "polling_sop"
POLLING_SOP_META_NAMESPACE = "polling_sop_meta"
POLLING_SOP_CLOUD_CACHE_KEY = "cloud_initialized_v2"
POLLING_WORK_ORDER_NAMESPACE = "polling_work_order"
POLLING_WORK_ORDER_SUPERSEDED = "polling_work_order_superseded"
POLLING_WORK_ORDER_SECRET_NAMESPACE = "polling_work_order_secret"
POLLING_WORK_ORDER_SECRET_KEY = "hmac"
POLLING_UNITS = tuple(f"{index}#" for index in range(1, 7))
POLLING_UNIT_GROUPS = (POLLING_UNITS[:3], POLLING_UNITS[3:])
POLLING_SOP_SCOPES = frozenset({"110", "A", "B", "C", "D", "E", "H"})
POLLING_H_DUTY_RECORD_ID = "h_duty_account"
POLLING_SOP_MAX_FILE_BYTES = 200 * 1024 * 1024
POLLING_SOP_MAX_FILES = 10
POLLING_SOP_MAX_TOTAL_BYTES = 200 * 1024 * 1024
POLLING_SOP_MAX_STEPS = 30
POLLING_WORK_ORDER_MAX_EXPANDED_STEPS = 100
POLLING_STEP_MAX_SECONDS = 24 * 60 * 60
POLLING_STEP_PHOTO_MAX_BYTES = 8 * 1024 * 1024
POLLING_STEP_ATTACHMENT_MAX_BYTES = 20 * 1024 * 1024
STEP_ATTACHMENT_MIME = "application/octet-stream"
POLLING_STEP_MAX_PHOTOS = 5
POLLING_WORK_ORDER_MAX_PHOTOS = 100
POLLING_WORK_ORDER_MAX_PHOTO_BYTES = 200 * 1024 * 1024
POLLING_STEP_PHOTO_MAX_PIXELS = 40_000_000
POLLING_STEP_PHOTO_MAX_DIMENSION = 12_000
POLLING_STEP_PHOTO_MIME_TYPES = frozenset(
    {"image/jpeg", "image/png", "image/webp"}
)


def _prepare_step_photo(content: bytes, file_name: str, mime_type: str) -> tuple[bytes, str, str]:
    from PIL import Image, ImageOps, UnidentifiedImageError

    mime_type = str(mime_type or "").strip().lower()
    if mime_type not in {"", "application/octet-stream"} and not mime_type.startswith("image/"):
        raise PortalError("只能上传图片作为操作照片。")
    heif_brands = {b"heic", b"heix", b"hevc", b"hevx", b"mif1", b"msf1", b"heif"}
    brands = {content[index:index + 4] for index in range(8, min(len(content), 48), 4)}
    heif = ((content[4:8] == b"ftyp" and bool(brands & heif_brands) and not brands & {b"avif", b"avis"})
            or Path(file_name or "").suffix.lower() in {".heic", ".heif", ".hif"}
            or mime_type in {"image/heic", "image/heif", "image/heic-sequence", "image/heif-sequence"})
    if heif:
        from .pre_shift_photo import register_heif_opener

        if register_heif_opener is None:
            raise PortalError("当前程序的 HEIC 解码组件不可用，请将操作照片转为 JPG 或 PNG 后上传。")

    try:
        with Image.open(io.BytesIO(content)) as image:
            width, height = image.size
            if (width > POLLING_STEP_PHOTO_MAX_DIMENSION or height > POLLING_STEP_PHOTO_MAX_DIMENSION
                    or width * height > POLLING_STEP_PHOTO_MAX_PIXELS):
                raise PortalError("操作照片像素或尺寸超过限制。")
            detected = Image.MIME.get(image.format, "")
            convert = image.format in {"HEIF", "AVIF"}
            if not convert and detected not in POLLING_STEP_PHOTO_MIME_TYPES:
                raise PortalError("此操作照片格式不受支持，请上传 JPG、PNG、WebP、HEIC 或 AVIF 照片。")
            image.load()
            if convert:
                with ImageOps.exif_transpose(image) as oriented, oriented.convert("RGB") as rgb:
                    rgb.thumbnail((4096, 4096))
                    buffer = io.BytesIO()
                    rgb.save(buffer, format="JPEG", quality=90, optimize=True)
                converted = buffer.getvalue()
                if len(converted) > POLLING_STEP_PHOTO_MAX_BYTES:
                    raise PortalError("转换后的操作照片超过 8MB，请缩小后重试。")
                return converted, str(Path(file_name or "step_photo").with_suffix(".jpg")), "image/jpeg"
    except Image.DecompressionBombError as exc:
        raise PortalError("操作照片像素或尺寸超过限制。") from exc
    except (UnidentifiedImageError, OSError, ValueError, SyntaxError) as exc:
        raise PortalError("操作照片无法解码，请从相册重新导出后上传。") from exc
    return content, file_name, detected


POLLING_WORK_ORDER_TEMPLATE_NAME = "轮巡操作流程.xlsx"
POLLING_WORK_ORDER_CACHE_NAME = "轮巡操作流程.v3.xlsx"
POLLING_WORK_ORDER_MAX_BYTES = 20 * 1024 * 1024
POLLING_SOP_APP_TOKEN = "HU38bc1vnamMK9sCeOgclUvXnFc"
POLLING_SOP_TABLE_ID = "tbl5KlqJAhpqWbK4"
POLLING_SOP_CLOUD_FIELDS = {
    "SOP标识": 1,
    "楼栋": 1,
    "工单类型": 1,
    "步骤数据": 1,
    "附件": 17,
    "附件元数据": 1,
    "记录版本": 2,
    "创建时间": 1,
    "更新时间": 1,
    "创建人": 1,
    "更新人": 1,
    "内容哈希": 1,
    "状态": 1,
}
WORK_ORDER_TYPES = frozenset({"polling", "maintenance", "adjust"})
ADJUST_COOLING_MODES = {
    "1#": "停机状态",
    "2#": "板换模式",
    "3#": "预冷模式",
    "4#": "制冷模式",
}


class PollingWorkOrderTokenError(PortalError):
    status_code = 403


def _flag(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "on", "是"}


def _safe_file_name(value: Any) -> str:
    name = Path(str(value or "").strip()).name
    name = re.sub(r"[\x00-\x1f<>:\"/\\|?*]+", "_", name).strip(" .")
    return name[:160] or "attachment.bin"


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _excel_text(value: Any) -> str:
    text = str(value or "")
    return f"'{text}" if text.startswith(("=", "+", "-", "@")) else text


def _polling_unit_group(unit: str) -> tuple[str, ...]:
    return next((group for group in POLLING_UNIT_GROUPS if unit in group), ())


def _work_order_type(value: Any) -> str:
    normalized = str(value or "polling").strip().lower()
    if normalized not in WORK_ORDER_TYPES:
        raise PortalError("工单类型必须是 maintenance、polling 或 adjust。")
    return normalized


def _stored_work_order_type(payload: dict | None) -> str:
    normalized = str((payload or {}).get("work_type") or "polling").strip().lower()
    return normalized if normalized in WORK_ORDER_TYPES else "polling"


def _run_label(work_type: str, run: dict) -> str:
    if work_type == "adjust":
        return str(run.get("label") or "设备调整作业")
    if work_type == "maintenance":
        return "维保作业"
    return f"{run.get('from_unit') or ''}→{run.get('to_unit') or ''}"


def _adjust_cooling_sop_tokens(steps: list[dict]) -> set[str]:
    content = "\n".join(str(step.get("content") or "") for step in steps)
    return {
        token
        for token in ("{{from}}", "{{to}}", "{{other}}")
        if token in content
    }


def _adjust_sop_type(sop: dict) -> str:
    value = sop.get("adjust_sop_type")
    if value not in (None, "", "normal", "cooling"):
        raise PortalError("调整 SOP 类型必须为 normal 或 cooling。")
    return value or ("cooling" if _adjust_cooling_sop_tokens(sop.get("steps") or []) == {"{{from}}"} else "normal")


class PollingSopCloudStore:
    _schema_ready = False
    _schema_lock = threading.Lock()

    def __init__(self) -> None:
        from upload_event_module.services.http_client import FeishuHttpClient

        self.client = FeishuHttpClient(retries=1)
        self.root = (
            "https://open.feishu.cn/open-apis/bitable/v1/apps/"
            f"{POLLING_SOP_APP_TOKEN}/tables/{POLLING_SOP_TABLE_ID}"
        )
        self._cache_lock = threading.RLock()
        self._cache: list[dict] = []
        self._cache_until = 0.0

    @staticmethod
    def _token() -> str:
        from upload_event_module.services.feishu_token_manager import token_manager

        return token_manager.get_tenant_token()

    def _request(self, method: str, path: str, body=None, params=None) -> dict:
        if method != "GET":
            from .portal_service import external_real_write_guard

            guard = external_real_write_guard()
            if not guard.get("real_write_allowed"):
                raise PortalError(str(guard.get("reason") or "真实飞书写入未确认。"))
        payload = self.client.request_json(
            method,
            self.root + "/" + path.lstrip("/"),
            headers={"Authorization": "Bearer " + self._token()},
            params=params or {},
            json_payload=body,
            retries=1 if method == "GET" else 0,
        )
        if int(payload.get("code") or 0):
            raise PortalError(
                f"SOP多维表请求失败：code={payload.get('code')}，{payload.get('msg') or ''}"
            )
        return payload.get("data") if isinstance(payload.get("data"), dict) else {}

    def ensure_schema(self) -> None:
        if type(self)._schema_ready:
            return
        with type(self)._schema_lock:
            if type(self)._schema_ready:
                return
            fields = {
                str(item.get("field_name") or ""): item
                for item in self._request("GET", "fields", params={"page_size": 100}).get("items", [])
            }
            for name, field_type in POLLING_SOP_CLOUD_FIELDS.items():
                current = fields.get(name)
                if current and int(current.get("type") or 0) != field_type:
                    raise PortalError(f"SOP多维表字段类型错误：{name}")
                if not current:
                    self._request("POST", "fields", {"field_name": name, "type": field_type})
            type(self)._schema_ready = True

    def list_records(self) -> list[dict]:
        records: list[dict] = []
        page_token = ""
        while True:
            params = {"page_size": 500}
            if page_token:
                params["page_token"] = page_token
            page = self._request("GET", "records", params=params)
            records.extend(item for item in page.get("items", []) if isinstance(item, dict))
            if not page.get("has_more"):
                return records
            page_token = str(page.get("page_token") or "")
            if not page_token:
                raise PortalError("SOP多维表分页游标无效。")

    @staticmethod
    def _decode(record: dict) -> dict | None:
        fields = record.get("fields") if isinstance(record.get("fields"), dict) else {}
        sop_id = str(fields.get("SOP标识") or "").strip()
        if not sop_id or str(fields.get("状态") or "启用").strip() == "已删除":
            return None
        try:
            steps = json.loads(str(fields.get("步骤数据") or "[]"))
            attachment_meta = json.loads(str(fields.get("附件元数据") or "[]"))
        except (TypeError, ValueError) as exc:
            raise PortalError(f"SOP云端数据格式错误：{sop_id}") from exc
        adjust_type = steps[0].pop("adjust_sop_type", None) if isinstance(steps, list) and steps and isinstance(steps[0], dict) else None
        if adjust_type is not None:
            adjust_type = _adjust_sop_type({"adjust_sop_type": adjust_type})
        raw_attachments = fields.get("附件") if isinstance(fields.get("附件"), list) else []
        tokens = {
            str(item.get("file_token") or item.get("token") or ""): item
            for item in raw_attachments
            if isinstance(item, dict)
        }
        attachments = []
        for index, item in enumerate(attachment_meta if isinstance(attachment_meta, list) else []):
            if not isinstance(item, dict):
                continue
            token = str(item.get("file_token") or "")
            remote = tokens.get(token) or (raw_attachments[index] if index < len(raw_attachments) else {})
            attachments.append(
                {
                    **item,
                    "file_token": token or str((remote or {}).get("file_token") or (remote or {}).get("token") or ""),
                    "name": str(item.get("name") or (remote or {}).get("name") or "SOP附件"),
                    "_cloud_download_url": str((remote or {}).get("url") or ""),
                }
            )
        return {
            "sop_id": sop_id,
            "work_type": str(fields.get("工单类型") or "polling"),
            "scope": str(fields.get("楼栋") or "").replace("楼", "").upper(),
            "name": str(fields.get("文本") or ""),
            "steps": steps if isinstance(steps, list) else [],
            **({"adjust_sop_type": adjust_type} if adjust_type is not None else {}),
            "attachments": attachments,
            "version": int(float(fields.get("记录版本") or 0)),
            "created_at": str(fields.get("创建时间") or ""),
            "updated_at": str(fields.get("更新时间") or ""),
            "created_by": str(fields.get("创建人") or ""),
            "updated_by": str(fields.get("更新人") or ""),
            "_cloud_record_id": str(record.get("record_id") or ""),
        }

    def list_sops(self, *, force: bool = False) -> list[dict]:
        with self._cache_lock:
            if not force and time.monotonic() < self._cache_until:
                return copy.deepcopy(self._cache)
        items = [sop for record in self.list_records() if (sop := self._decode(record))]
        with self._cache_lock:
            self._cache = copy.deepcopy(items)
            self._cache_until = time.monotonic() + 15.0
        return items

    def get_sop(self, sop_id: str, *, force: bool = False) -> dict | None:
        return next((sop for sop in self.list_sops(force=force) if sop["sop_id"] == sop_id), None)

    def invalidate(self) -> None:
        with self._cache_lock:
            self._cache_until = 0.0

    def close(self) -> None:
        self.client.close()

    @staticmethod
    def _fields(sop: dict) -> dict:
        steps = copy.deepcopy(sop.get("steps") or [])
        # Keep the legacy JSON array shape; subtype metadata never enters step content.
        if steps and _stored_work_order_type(sop) == "adjust" and sop.get("adjust_sop_type"):
            steps[0]["adjust_sop_type"] = _adjust_sop_type(sop)
        attachments = [
            {key: value for key, value in item.items() if key in {"attachment_id", "name", "size", "sha256", "file_token", "created_at", "created_by"}}
            for item in sop.get("attachments") or []
        ]
        fields = {
            "文本": str(sop.get("name") or ""),
            "SOP标识": str(sop.get("sop_id") or ""),
            "楼栋": str(sop.get("scope") or "") + "楼",
            "工单类型": str(sop.get("work_type") or "polling"),
            "步骤数据": json.dumps(steps, ensure_ascii=False, separators=(",", ":")),
            "附件": [{"file_token": item["file_token"]} for item in attachments if item.get("file_token")],
            "附件元数据": json.dumps(attachments, ensure_ascii=False, separators=(",", ":")),
            "记录版本": int(sop.get("version") or 0),
            "创建时间": str(sop.get("created_at") or ""),
            "更新时间": str(sop.get("updated_at") or ""),
            "创建人": str(sop.get("created_by") or ""),
            "更新人": str(sop.get("updated_by") or ""),
            "内容哈希": hashlib.sha256(json.dumps([steps, attachments], ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest(),
            "状态": "启用",
        }
        return fields

    def save_sop(self, sop: dict, *, expected_version: int, allow_create: bool = False) -> dict:
        self.ensure_schema()
        cloud_items = self.list_sops(force=True)
        sop_id = str(sop.get("sop_id") or "")
        existing = next((item for item in cloud_items if item["sop_id"] == sop_id), None)
        if any(
            item["sop_id"] != sop_id
            and str(item.get("scope") or "").strip().upper() == str(sop.get("scope") or "").strip().upper()
            and _stored_work_order_type(item) == _stored_work_order_type(sop)
            and str(item.get("name") or "").strip().casefold() == str(sop.get("name") or "").strip().casefold()
            for item in cloud_items
        ):
            raise PortalConflictError("同楼栋、同类型的同名 SOP 已在多维存在，请先修改名称。")
        if existing and int(existing.get("version") or 0) != int(expected_version or 0):
            raise PortalConflictError("SOP 已被其他电脑修改，请刷新后重试。")
        if not existing and expected_version and not allow_create:
            raise PortalConflictError("SOP 云端版本不存在，请刷新后重试。")
        body = {"fields": self._fields(sop)}
        if existing:
            record = self._request("PUT", f"records/{existing['_cloud_record_id']}", body).get("record") or {}
        else:
            from upload_event_module.services.feishu_service import _stable_uuid4_client_token

            client_token = _stable_uuid4_client_token(
                "clipflow:polling-sop:" + str(sop.get("sop_id") or "")
            )
            record = self._request(
                "POST", "records", body, params={"client_token": client_token}
            ).get("record") or {}
        result = copy.deepcopy(sop)
        result["_cloud_record_id"] = str(record.get("record_id") or (existing or {}).get("_cloud_record_id") or "")
        self.invalidate()
        return result

    def upload_attachment(self, path: Path, file_name: str) -> str:
        size = path.stat().st_size
        if not 0 < size <= POLLING_SOP_MAX_FILE_BYTES:
            raise PortalError("SOP 单个附件须非空且不能超过 200MB。")
        if size > 20 * 1024 * 1024:
            return self._upload_attachment_parts(path, file_name, size)
        payload = self.client.request_file_json(
            "POST",
            "https://open.feishu.cn/open-apis/drive/v1/medias/upload_all",
            headers={"Authorization": "Bearer " + self._token()},
            data={"file_name": file_name, "parent_type": "bitable_file", "parent_node": POLLING_SOP_APP_TOKEN, "size": str(path.stat().st_size)},
            file_path=str(path),
            file_name=file_name,
            retries=1,
        )
        if int(payload.get("code") or 0) or not str((payload.get("data") or {}).get("file_token") or ""):
            raise PortalError(f"SOP附件上传失败：{payload.get('msg') or '未返回文件标识'}")
        return str(payload["data"]["file_token"])

    def _upload_attachment_parts(self, path: Path, file_name: str, size: int) -> str:
        root = "https://open.feishu.cn/open-apis/drive/v1/medias/"
        headers = {"Authorization": "Bearer " + self._token()}

        def checked(payload):
            if int(payload.get("code") or 0):
                raise PortalError(f"SOP附件分片上传失败：{payload.get('msg') or '未知错误'}")
            return payload.get("data") or {}

        prepared = checked(self.client.request_json("POST", root + "upload_prepare", headers=headers,
            json_payload={"file_name": file_name, "parent_type": "bitable_file",
                          "parent_node": POLLING_SOP_APP_TOKEN, "size": size}, retries=0))
        upload_id = prepared.get("upload_id")
        block_size, block_num = prepared.get("block_size"), prepared.get("block_num")
        if not isinstance(upload_id, str) or not upload_id or type(block_size) is not int \
                or not 0 < block_size <= 16 * 1024 * 1024 or type(block_num) is not int \
                or block_num != (size + block_size - 1) // block_size:
            raise PortalError("SOP附件分片上传参数无效，已停止上传。")
        # Reuse the pooled multipart client; only one bounded part is held in memory.
        with path.open("rb") as source, tempfile.TemporaryDirectory(prefix="sop-parts-", dir=path.parent) as temp:
            part_path = Path(temp) / "part.bin"
            for seq in range(block_num):
                part = source.read(min(block_size, size - seq * block_size))
                if len(part) != min(block_size, size - seq * block_size):
                    raise PortalError("SOP附件内容已变化，分片不足，未完成上传。")
                part_path.write_bytes(part)
                checked(self.client.request_file_json("POST", root + "upload_part", headers=headers,
                    data={"upload_id": upload_id, "seq": str(seq), "size": str(len(part)),
                          "checksum": str(zlib.adler32(part) & 0xFFFFFFFF)},
                    file_path=str(part_path), file_name="part.bin", retries=1))
            if source.read(1):
                raise PortalError("SOP附件内容已变化，未完成上传。")
        finished = checked(self.client.request_json("POST", root + "upload_finish", headers=headers,
            json_payload={"upload_id": upload_id, "block_num": block_num}, retries=0))
        file_token = str(finished.get("file_token") or "").strip()
        if not file_token:
            raise PortalError("SOP附件分片上传完成但未返回文件标识。")
        return file_token

    def download_attachment(self, attachment: dict, destination: Path | None = None) -> bytes | None:
        file_token = str(attachment.get("file_token") or "").strip()
        if not file_token:
            raise PortalError("SOP附件缺少有效的飞书文件标识。")
        download_url = str(attachment.get("_cloud_download_url") or "").strip()
        if download_url:
            try:
                parsed = urlsplit(download_url)
                if (parsed.scheme != "https" or parsed.hostname != "open.feishu.cn"
                        or parsed.username is not None or parsed.password is not None or parsed.port not in (None, 443)
                        or any(ord(char) < 32 for char in download_url)
                        or not parsed.path.startswith("/open-apis/drive/v1/medias/")):
                    raise ValueError("invalid attachment URL")
            except ValueError:
                raise PortalError("SOP附件下载地址无效。") from None
        url = download_url or "https://open.feishu.cn/open-apis/drive/v1/medias/" + quote(file_token, safe="") + "/download"
        from upload_event_module.services.http_client import FeishuHTTPError
        from upload_event_module.services.feishu_token_manager import TOKEN_ERROR_CODES, token_manager
        headers = {"Authorization": "Bearer " + self._token()}
        for attempt in range(2):
            try:
                if destination is not None:
                    self.client.download_to_file(url, destination, headers=headers, max_bytes=POLLING_SOP_MAX_FILE_BYTES)
                    content = Path(destination).read_bytes() if Path(destination).stat().st_size <= 65536 else b""
                else:
                    content, _ = self.client.request_bytes("GET", url, headers=headers, retries=0,
                                                         max_bytes=POLLING_SOP_MAX_FILE_BYTES)
                try:
                    payload = json.loads(content) if len(content) <= 65536 else {}
                except (ValueError, UnicodeError):
                    payload = {}
                if not isinstance(payload, dict) or type(payload.get("code")) is not int or payload["code"] not in TOKEN_ERROR_CODES:
                    return None if destination is not None else content
                if destination is not None:
                    Path(destination).unlink(missing_ok=True)
                if attempt:
                    raise PortalError("SOP附件下载授权已失效。")
            except FeishuHTTPError as exc:
                response = getattr(exc.__cause__, "response", None)
                try:
                    payload = response.json() if response is not None else {}
                except (ValueError, UnicodeError):
                    payload = {}
                expired = exc.category == "token" or (isinstance(payload, dict)
                    and type(payload.get("code")) is int and payload["code"] in TOKEN_ERROR_CODES)
                if attempt or not expired:
                    raise
            refreshed = token_manager.get_tenant_token(force_refresh=True)
            if not refreshed:
                raise PortalError("SOP附件授权刷新未完成。")
            headers = {"Authorization": "Bearer " + refreshed}

    def delete_sop(self, sop: dict) -> None:
        record_id = str(sop.get("_cloud_record_id") or "")
        if record_id:
            self._request("DELETE", f"records/{record_id}")
            self.invalidate()


class PollingWorkOrderService:
    _lock = threading.RLock()

    def __init__(self, state_store, cloud: PollingSopCloudStore | None = None) -> None:
        self.state_store = state_store
        self.cloud = cloud
        self.sop_root = Path(get_data_file_path("polling_sop")).resolve()
        self.work_order_root = Path(
            get_data_file_path("polling_work_orders")
        ).resolve()
        self.work_order_template_path = (
            Path(__file__).resolve().parent
            / "templates"
            / POLLING_WORK_ORDER_TEMPLATE_NAME
        )
        self._legacy_cloud_sync_lock = threading.Lock()
        self._legacy_cloud_sync_done = False
        self._cloud_bootstrap_lock = threading.Lock()
        self._cloud_bootstrap_running = False
        self._cloud_bootstrap_thread: threading.Thread | None = None
        self._cloud_bootstrap_last_started_at = 0.0
        self._manual_refresh_lock = threading.Lock()

    @staticmethod
    def _now_text() -> str:
        return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())

    def _public_sop(self, sop: dict) -> dict:
        result = copy.deepcopy(sop or {})
        if _stored_work_order_type(result) == "adjust":
            result["adjust_sop_type"] = _adjust_sop_type(result)
        result["cloud_sync_required"] = bool(self.cloud)
        result["cloud_sync_status"] = (
            "conflict" if sop.get("_cloud_sync_blocked")
            else "pending" if not sop.get("_cloud_record_id")
            else "synced"
        )
        result["cloud_sync_error"] = str(sop.get("_cloud_sync_error") or "")
        result.pop("_cloud_record_id", None)
        result.pop("_cloud_sync_error", None)
        result.pop("_cloud_sync_blocked", None)
        sop_id = str(result.get("sop_id") or "")
        result["attachments"] = [
            {
                **{key: value for key, value in item.items() if key not in {"path", "file_token", "_cloud_download_url"}},
                "download_url": (
                    f"/api/polling-sops/{quote(sop_id, safe='')}/attachments/"
                    f"{quote(str(item.get('attachment_id') or ''), safe='')}"
                ),
            }
            for item in result.get("attachments") or []
            if isinstance(item, dict)
        ]
        result["ready"] = bool(result.get("steps") and result.get("attachments"))
        return result

    def _cache_cloud_sop(self, remote: dict, *, persist: bool = True) -> dict:
        sop_id = str(remote.get("sop_id") or "")
        scope = str(remote.get("scope") or "").strip().upper()
        work_type = _work_order_type(remote.get("work_type"))
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}", sop_id) or scope not in POLLING_SOP_SCOPES:
            raise PortalError("SOP 云端标识或楼栋无效。")
        remote = {
            **copy.deepcopy(remote),
            "scope": scope,
            "work_type": work_type,
            "steps": self._normalized_steps(remote.get("steps"), work_type=work_type),
        }
        if work_type == "adjust":
            _adjust_sop_type(remote)
        name = str(remote.get("name") or "").strip()
        if not name or len(name) > 160:
            raise PortalError("SOP 云端名称不能为空且不能超过 160 个字符。")
        remote["name"] = name
        raw_attachments = remote.get("attachments") or []
        if not isinstance(raw_attachments, list) or len(raw_attachments) > POLLING_SOP_MAX_FILES:
            raise PortalError(f"SOP 云端附件不能超过 {POLLING_SOP_MAX_FILES} 个。")
        local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id) or {}
        local_attachments = {
            str(item.get("attachment_id") or ""): item
            for item in local.get("attachments") or []
            if isinstance(item, dict)
        }
        attachments = []
        total_size = 0
        for item in raw_attachments:
            if not isinstance(item, dict):
                raise PortalError("SOP 云端附件格式无效。")
            attachment = copy.deepcopy(item)
            if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}", str(attachment.get("attachment_id") or "")):
                raise PortalError("SOP 云端附件标识无效。")
            if not re.fullmatch(r"[A-Za-z0-9_-]{8,256}", str(attachment.get("file_token") or "")):
                raise PortalError("SOP 云端附件缺少有效的飞书文件标识。")
            try:
                size = int(attachment.get("size") or 0)
            except (TypeError, ValueError) as exc:
                raise PortalError("SOP 云端附件大小无效。") from exc
            if size < 0 or size > POLLING_SOP_MAX_FILE_BYTES:
                raise PortalError("SOP 云端单个附件不能超过 200MB。")
            total_size += size
            if total_size > POLLING_SOP_MAX_TOTAL_BYTES:
                raise PortalError("SOP 云端附件总大小不能超过 200MB。")
            digest = str(attachment.get("sha256") or "").strip().lower()
            if digest and not re.fullmatch(r"[0-9a-f]{64}", digest):
                raise PortalError("SOP 云端附件校验值无效。")
            attachment["size"] = size
            attachment["sha256"] = digest
            attachment["name"] = _safe_file_name(attachment.get("name"))
            existing = local_attachments.get(str(attachment.get("attachment_id") or "")) or {}
            path = str(existing.get("path") or "")
            if any(existing.get(key) != attachment.get(key) for key in ("file_token", "sha256", "size")):
                revision = hashlib.sha256(str((attachment.get("file_token"), digest, size)).encode()).hexdigest()[:12]
                path = str(self._sop_directory(sop_id) / f"{attachment['attachment_id']}_{revision}_{attachment['name']}")
            if not path:
                directory = self._sop_directory(sop_id)
                path = str((directory / f"{attachment.get('attachment_id')}_{_safe_file_name(attachment.get('name'))}").resolve())
            attachment["path"] = path
            attachments.append(attachment)
        cached = {**copy.deepcopy(remote), "attachments": attachments}
        if persist and cached != local:
            self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, cached)
        return cached

    def _sync_legacy_local_sops(
        self, cloud_items: list[dict], *, force: bool = False
    ) -> tuple[list[dict], list[dict], int]:
        if not self.cloud or (self._legacy_cloud_sync_done and not force):
            return cloud_items, [], 0
        with self._legacy_cloud_sync_lock:
            if self._legacy_cloud_sync_done and not force:
                return cloud_items, [], 0
            cloud_by_id = {str(item.get("sop_id") or ""): item for item in cloud_items}
            known_ids = set(cloud_by_id)
            known_names = {
                (
                    str(item.get("scope") or "").strip().upper(),
                    _stored_work_order_type(item),
                    str(item.get("name") or "").strip().casefold(),
                )
                for item in cloud_items
            }
            pending: list[dict] = []
            changed = False
            uploaded_count = 0
            uploaded_locals: dict[str, dict] = {}
            documents = self.state_store.list_documents(POLLING_SOP_NAMESPACE)
            for document in documents:
                local = copy.deepcopy(document.get("payload") or {})
                sop_id = str(local.get("sop_id") or "").strip()
                if not sop_id:
                    continue
                def keep_pending(message: str, *, blocked: str = "") -> None:
                    local["_cloud_sync_error"] = str(message)[:500]
                    local["_cloud_sync_blocked"] = blocked
                    self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, local)
                    pending.append(local)

                remote = cloud_by_id.get(sop_id)
                if remote:
                    if int(local.get("version") or 0) > int(remote.get("version") or 0):
                        if force:
                            raise PortalConflictError("本地 SOP 与多维存在版本冲突，本地资料未修改。")
                        keep_pending("本地 SOP 版本高于多维，请人工核对后再同步。", blocked="version_conflict")
                    elif (int(local.get("version") or 0) == int(remote.get("version") or 0)
                          and _stored_work_order_type(local) == _stored_work_order_type(remote) == "adjust"
                          and _adjust_sop_type(local) != _adjust_sop_type(remote)):
                        keep_pending("本地 SOP 类型与多维不一致，请人工核对后再同步。", blocked="content_conflict")
                    continue
                if str(local.get("_cloud_record_id") or "").strip():
                    keep_pending("多维中的原 SOP 记录已不存在，请人工核对后再同步。", blocked="remote_missing")
                    continue
                try:
                    scope = str(local.get("scope") or "").strip().upper()
                    work_type = _work_order_type(local.get("work_type"))
                    name = str(local.get("name") or "").strip()
                    if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}", sop_id) or scope not in POLLING_SOP_SCOPES:
                        raise PortalError("本地旧 SOP 标识或楼栋无效。")
                    if not name or len(name) > 160:
                        raise PortalError("本地旧 SOP 名称无效。")
                    name_key = (scope, work_type, name.casefold())
                    if name_key in known_names:
                        keep_pending("同楼栋、同类型已有同名多维 SOP，请先核对并修改本地名称。", blocked="name_conflict")
                        continue
                    local.update(
                        scope=scope,
                        work_type=work_type,
                        name=name,
                        steps=self._normalized_steps(local.get("steps"), work_type=work_type),
                    )
                    attachments = copy.deepcopy(local.get("attachments") or [])
                    if not isinstance(attachments, list) or len(attachments) > POLLING_SOP_MAX_FILES:
                        raise PortalError("本地旧 SOP 附件数量无效。")
                    total_size = 0
                    for attachment in attachments:
                        if not isinstance(attachment, dict):
                            raise PortalError("本地旧 SOP 附件格式无效。")
                        attachment_id = str(attachment.get("attachment_id") or "")
                        if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}", attachment_id):
                            raise PortalError("本地旧 SOP 附件标识无效。")
                        file_token = str(attachment.get("file_token") or "").strip()
                        if file_token:
                            if not re.fullmatch(r"[A-Za-z0-9_-]{8,256}", file_token):
                                raise PortalError("本地旧 SOP 飞书附件标识无效。")
                            try:
                                size = int(attachment.get("size") or 0)
                            except (TypeError, ValueError) as exc:
                                raise PortalError("本地 SOP 附件大小无效。") from exc
                            total_size += size
                            if size < 0 or size > POLLING_SOP_MAX_FILE_BYTES or total_size > POLLING_SOP_MAX_TOTAL_BYTES:
                                raise PortalError("本地旧 SOP 附件大小超限。")
                            attachment["name"] = _safe_file_name(attachment.get("name"))
                            continue
                        path = Path(str(attachment.get("path") or "")).resolve()
                        directory = self._sop_directory(sop_id)
                        if not path.is_file() or not path.is_relative_to(directory):
                            raise PortalError(f"本地旧 SOP 附件不存在：{_safe_file_name(attachment.get('name'))}")
                        size = path.stat().st_size
                        total_size += size
                        if size > POLLING_SOP_MAX_FILE_BYTES or total_size > POLLING_SOP_MAX_TOTAL_BYTES:
                            raise PortalError("本地旧 SOP 附件大小超限。")
                        digest_value = _file_sha256(path)
                        expected_hash = str(attachment.get("sha256") or "").strip().lower()
                        if expected_hash and digest_value != expected_hash:
                            raise PortalError(f"本地旧 SOP 附件校验失败：{path.name}")
                        attachment.update(size=size, sha256=digest_value, name=_safe_file_name(attachment.get("name")))
                        attachment["file_token"] = self.cloud.upload_attachment(path, attachment["name"])
                        local["attachments"] = attachments
                        self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, local)
                    local["attachments"] = attachments
                    local.pop("_cloud_sync_error", None)
                    local.pop("_cloud_sync_blocked", None)
                    self.cloud.save_sop(local, expected_version=0, allow_create=True)
                    known_ids.add(sop_id)
                    known_names.add(name_key)
                    changed = True
                    uploaded_count += 1
                    uploaded_locals[sop_id] = copy.deepcopy(local)
                except PortalConflictError as exc:
                    existing = self.cloud.get_sop(sop_id, force=True)
                    if existing:
                        remote_steps = self._normalized_steps(existing.get("steps"), work_type=_stored_work_order_type(existing))
                        if int(local.get("version") or 0) >= int(existing.get("version") or 0) and (
                            local.get("steps") != remote_steps or _stored_work_order_type(local) == "adjust"
                            and _adjust_sop_type(local) != _adjust_sop_type(existing)
                        ):
                            keep_pending("本地步骤与多维同一 SOP 不一致，请人工核对后再同步。", blocked="content_conflict")
                        else:
                            known_ids.add(sop_id)
                            changed = True
                    else:
                        message = str(exc) or "SOP 多维版本冲突，请刷新后核对。"
                        keep_pending(message, blocked="name_conflict" if "同名" in message else "content_conflict")
                except Exception as exc:
                    print(f"[ClipFlow] 本地旧 SOP 云端迁移待重试: sop_id={sop_id}, error={exc}")
                    keep_pending(str(exc))
            if changed:
                cloud_items = self.cloud.list_sops(force=True)
                visible_ids = {str(item.get("sop_id") or "") for item in cloud_items}
                for uploaded_id, uploaded in uploaded_locals.items():
                    if uploaded_id in visible_ids:
                        continue
                    uploaded["_cloud_sync_error"] = "多维写入已返回成功，但列表尚未查到该 SOP；本地已保留，稍后重试核验。"
                    uploaded["_cloud_sync_blocked"] = ""
                    self.state_store.put_document(POLLING_SOP_NAMESPACE, uploaded_id, uploaded)
                    pending.append(uploaded)
                    uploaded_count -= 1
            self._legacy_cloud_sync_done = not pending
            return cloud_items, pending, uploaded_count

    def _cloud_sops(self, *, force: bool = False) -> list[dict] | None:
        if not self.cloud:
            return None
        try:
            cloud_items, pending, _uploaded_count = self._sync_legacy_local_sops(
                self.cloud.list_sops(force=force)
            )
            pending_ids = {str(item.get("sop_id") or "") for item in pending}
            return [self._cache_cloud_sop(item) for item in cloud_items if str(item.get("sop_id") or "") not in pending_ids] + pending
        except Exception as exc:
            print(f"[ClipFlow] SOP cloud read failed, using local cache: {exc}")
            return None

    def _local_sops(self) -> list[dict]:
        return [
            document.get("payload") or {}
            for document in self.state_store.list_documents(POLLING_SOP_NAMESPACE)
            if isinstance(document.get("payload"), dict)
        ]

    def bootstrap_pending_local_sops(self) -> None:
        if self.cloud and any(
            not item.get("_cloud_record_id") and not item.get("_cloud_sync_blocked")
            for item in self._local_sops()
        ):
            self._legacy_cloud_sync_done = False
            self._start_local_cache_bootstrap()

    def _local_cache_initialized(self, scope: str = "", work_type: str = "") -> bool:
        marker = self.state_store.get_document(
            POLLING_SOP_META_NAMESPACE, POLLING_SOP_CLOUD_CACHE_KEY
        )
        if isinstance(marker, dict) and marker.get("initialized"):
            return True
        scoped = self.state_store.get_document(
            POLLING_SOP_META_NAMESPACE,
            f"{POLLING_SOP_CLOUD_CACHE_KEY}:{scope}:{work_type}",
        ) if scope else None
        return bool(scoped and scoped.get("initialized"))

    def refresh_sops(self, scope: str, work_type: str = "polling") -> dict:
        scope = str(scope or "").strip().upper()
        work_type = _work_order_type(work_type)
        if scope not in POLLING_SOP_SCOPES:
            raise PortalError("请在明确的单楼页面同步 SOP。")
        if not self.cloud:
            raise PortalError("尚未配置 SOP 多维表连接。")
        if not self._manual_refresh_lock.acquire(blocking=False):
            raise PortalConflictError("SOP 正在同步，请稍后重试。")
        try:
            with self._lock:
                remote = self.cloud.list_sops(force=True)
                if not isinstance(remote, list):
                    raise PortalError("SOP 多维数据格式无效，本地资料未修改。")
                remote, pending, uploaded_count = self._sync_legacy_local_sops(
                    remote, force=True
                )
                pending_ids = {str(item.get("sop_id") or "") for item in pending}
                matching = [item for item in remote if str(item.get("sop_id") or "") not in pending_ids and str(item.get("scope") or "").strip().upper() == scope and _stored_work_order_type(item) == work_type]
                prepared = [self._cache_cloud_sop(item, persist=False) for item in matching]
                updates = {item["sop_id"]: item for item in prepared}
                if len(updates) != len(prepared):
                    raise PortalConflictError("多维表存在重复 SOP 标识，请先处理后再同步。")
                for sop_id, item in updates.items():
                    local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id)
                    if local and (str(local.get("scope") or "").upper() != scope or _stored_work_order_type(local) != work_type or int(local.get("version") or 0) > int(item.get("version") or 0)):
                        raise PortalConflictError("本地 SOP 与云端存在范围或版本冲突，本地资料未修改。")
                local_documents = self.state_store.list_documents(POLLING_SOP_NAMESPACE)
                self.state_store.put_documents(POLLING_SOP_NAMESPACE, updates)
                for document in local_documents:
                    item = document.get("payload") or {}
                    sop_id = str(document.get("key") or "")
                    if (
                        sop_id
                        and sop_id not in updates
                        and sop_id not in pending_ids
                        and str(item.get("scope") or "").strip().upper() == scope
                        and _stored_work_order_type(item) == work_type
                    ):
                        self.state_store.delete_document(POLLING_SOP_NAMESPACE, sop_id)
                updated_at = self._now_text()
                pending_for_scope = [
                    item for item in pending
                    if str(item.get("scope") or "").strip().upper() == scope
                    and _stored_work_order_type(item) == work_type
                ]
                if not pending_for_scope:
                    self.state_store.put_document(
                        POLLING_SOP_META_NAMESPACE,
                        f"{POLLING_SOP_CLOUD_CACHE_KEY}:{scope}:{work_type}",
                        {"initialized": True, "updated_at": updated_at, "record_count": len(updates)},
                    )
                items = [self._public_sop(item) for item in self._local_sops() if str(item.get("scope") or "").strip().upper() == scope and _stored_work_order_type(item) == work_type]
                return {
                    "items": sorted(items, key=lambda item: str(item.get("name") or "").casefold()),
                    "synced_count": len(updates),
                    "uploaded_count": uploaded_count,
                    "pending_upload_count": len(pending),
                    "updated_at": updated_at,
                }
        finally:
            self._manual_refresh_lock.release()

    def _refresh_local_cache_from_cloud(self) -> bool:
        if not self.cloud:
            return False
        with self._lock:
            cloud_items = self._cloud_sops(force=True)
            if cloud_items is None or not self._legacy_cloud_sync_done:
                return False
            cloud_ids = {
                str(item.get("sop_id") or "")
                for item in cloud_items
                if str(item.get("sop_id") or "")
            }
            for document in self.state_store.list_documents(POLLING_SOP_NAMESPACE):
                sop_id = str(document.get("key") or "")
                if sop_id and sop_id not in cloud_ids:
                    self.state_store.delete_document(POLLING_SOP_NAMESPACE, sop_id)
            self.state_store.put_document(
                POLLING_SOP_META_NAMESPACE,
                POLLING_SOP_CLOUD_CACHE_KEY,
                {
                    "initialized": True,
                    "record_count": len(cloud_ids),
                    "updated_at": self._now_text(),
                },
            )
            return True

    def _start_local_cache_bootstrap(self) -> None:
        with self._cloud_bootstrap_lock:
            now = time.monotonic()
            if self._cloud_bootstrap_running or now - self._cloud_bootstrap_last_started_at < 30:
                return
            self._cloud_bootstrap_running = True
            self._cloud_bootstrap_last_started_at = now

        def worker() -> None:
            try:
                self._refresh_local_cache_from_cloud()
            finally:
                with self._cloud_bootstrap_lock:
                    self._cloud_bootstrap_running = False

        thread = threading.Thread(
            target=worker,
            name="PollingSopLocalCacheBootstrap",
            daemon=True,
        )
        self._cloud_bootstrap_thread = thread
        thread.start()

    def _wait_local_cache_bootstrap(self, timeout: float = 5.0) -> None:
        thread = self._cloud_bootstrap_thread
        if thread and thread.is_alive():
            thread.join(timeout=max(0.0, float(timeout or 0.0)))

    def list_sops(self, scope: str, work_type: str = "polling") -> list[dict]:
        scope = str(scope or "").strip().upper()
        work_type = _work_order_type(work_type)
        if scope not in POLLING_SOP_SCOPES:
            raise PortalError("请在明确的单楼页面读取 SOP。")
        source = self._local_sops()
        matching_source = [item for item in source if str(item.get("scope") or "").strip().upper() == scope and _stored_work_order_type(item) == work_type]
        has_unsynced_local = any(not item.get("_cloud_record_id") and not item.get("_cloud_sync_blocked") for item in matching_source)
        if self.cloud and has_unsynced_local:
            self._legacy_cloud_sync_done = False
        if self.cloud and (has_unsynced_local or not self._local_cache_initialized(scope, work_type)):
            if matching_source:
                self._start_local_cache_bootstrap()
            elif self._refresh_local_cache_from_cloud():
                source = self._local_sops()
        items = [self._public_sop(item) for item in source if str(item.get("scope") or "").strip().upper() == scope and _stored_work_order_type(item) == work_type]
        return sorted(items, key=lambda item: str(item.get("name") or "").casefold())

    def get_sop(self, sop_id: str, *, public: bool = True, refresh: bool = False) -> dict:
        sop_id = str(sop_id or "").strip()
        if self.cloud and refresh:
            try:
                remote = self.cloud.get_sop(sop_id, force=True)
            except Exception as exc:
                print(f"[ClipFlow] SOP cloud read failed, using local cache: {exc}")
            else:
                if not remote:
                    local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id)
                    if isinstance(local, dict):
                        raise PortalConflictError("多维中尚未查到该 SOP，本地资料已保留；请先同步多维后重试。")
                    raise PortalNotFoundError("轮巡 SOP 不存在。")
                sop = self._cache_cloud_sop(remote)
                return self._public_sop(sop) if public else copy.deepcopy(sop)
        sop = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id)
        if not isinstance(sop, dict) and self.cloud and not self._local_cache_initialized():
            if self._refresh_local_cache_from_cloud():
                sop = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id)
        if not isinstance(sop, dict):
            raise PortalNotFoundError("轮巡 SOP 不存在。")
        return self._public_sop(sop) if public else copy.deepcopy(sop)

    @staticmethod
    def _normalized_steps(value: Any, *, work_type: str = "polling") -> list[dict]:
        work_type = _work_order_type(work_type)
        raw_steps = value if isinstance(value, list) else []
        if len(raw_steps) > POLLING_SOP_MAX_STEPS:
            raise PortalError(f"SOP 步骤不能超过 {POLLING_SOP_MAX_STEPS} 条。")
        steps: list[dict] = []
        seen_step_ids: set[str] = set()
        for index, raw in enumerate(raw_steps):
            if not isinstance(raw, dict):
                raise PortalError(f"第 {index + 1} 个 SOP 步骤格式无效。")
            content = str(raw.get("content") or "").strip()
            if not content:
                raise PortalError(f"第 {index + 1} 个 SOP 步骤缺少操作内容。")
            if re.search(r"(?<!\{)\{(?:from|to|other)\}(?!\})", content):
                raise PortalError(
                    f"第 {index + 1} 个 SOP 步骤占位符必须使用 "
                    "{{from}}、{{to}}、{{other}}。"
                )
            if work_type == "maintenance" and re.search(
                r"\{\{(?:from|to|other)\}\}", content
            ):
                raise PortalError(
                    f"第 {index + 1} 个维保 SOP 步骤不能使用设备指向占位符。"
                )
            if len(content) > 5000:
                raise PortalError(f"第 {index + 1} 个 SOP 步骤内容过长。")
            operator_required = _flag(raw.get("operator_required"))
            reviewer_required = _flag(raw.get("reviewer_required"))
            photo_required = (
                True if "photo_required" not in raw else _flag(raw.get("photo_required"))
            )
            if not operator_required and not reviewer_required:
                raise PortalError(
                    f"第 {index + 1} 个 SOP 步骤至少需要操作人或现场审核人确认。"
                )
            try:
                time_limit_seconds = int(raw.get("time_limit_seconds") or 0)
            except (TypeError, ValueError) as exc:
                raise PortalError(
                    f"第 {index + 1} 个 SOP 步骤时间限制必须为整数秒。"
                ) from exc
            if time_limit_seconds not in range(POLLING_STEP_MAX_SECONDS + 1):
                raise PortalError(
                    f"第 {index + 1} 个 SOP 步骤时间限制必须在 0–{POLLING_STEP_MAX_SECONDS} 秒之间。"
                )
            raw_delay = raw.get("delay_reminder_minutes") or 0
            if isinstance(raw_delay, bool) or not re.fullmatch(r"\d+", str(raw_delay)):
                raise PortalError(f"第 {index + 1} 个 SOP 步骤延时提醒必须为整数分钟。")
            delay_reminder_minutes = int(raw_delay)
            if delay_reminder_minutes not in range(1441):
                raise PortalError(f"第 {index + 1} 个 SOP 步骤延时提醒必须在 1–1440 分钟之间，或关闭提醒。")
            step_id = str(raw.get("step_id") or uuid.uuid4().hex).strip()
            if step_id in seen_step_ids:
                raise PortalError("SOP 步骤标识重复，请重新打开后保存。")
            seen_step_ids.add(step_id)
            raw_rules = raw.get("repeat_rules") or []
            if not isinstance(raw_rules, list) or len(raw_rules) > 10:
                raise PortalError(f"第 {index + 1} 个 SOP 步骤循环规则最多 10 条。")
            repeat_rules: list[dict] = []
            for rule_index, rule in enumerate(raw_rules, start=1):
                if not isinstance(rule, dict):
                    raise PortalError(f"第 {index + 1} 步的第 {rule_index} 条循环规则格式无效。")
                raw_count = rule.get("count") or 0
                if isinstance(raw_count, bool) or not re.fullmatch(r"\d+", str(raw_count)):
                    raise PortalError(f"第 {index + 1} 步的第 {rule_index} 条循环总执行遍数必须为整数。")
                repeat_count = int(raw_count)
                if repeat_count not in range(1, 11):
                    raise PortalError(f"第 {index + 1} 步的第 {rule_index} 条循环总执行遍数必须为 1–10 遍。")
                repeat_rules.append({
                    "rule_id": str(rule.get("rule_id") or uuid.uuid4().hex),
                    "from_step_id": str(rule.get("from_step_id") or "").strip(),
                    "to_step_id": str(rule.get("to_step_id") or "").strip(),
                    "count": repeat_count,
                })
            steps.append(
                {
                    "step_id": step_id,
                    "order": index + 1,
                    "content": content,
                    "operator_required": operator_required,
                    "reviewer_required": reviewer_required,
                    "photo_required": photo_required,
                    "time_limit_seconds": time_limit_seconds,
                    "delay_reminder_minutes": delay_reminder_minutes,
                    "repeat_rules": repeat_rules,
                }
            )
        positions = {step["step_id"]: index for index, step in enumerate(steps)}
        expanded_count = len(steps)
        for index, step in enumerate(steps):
            for rule_index, rule in enumerate(step["repeat_rules"], start=1):
                start = positions.get(rule["from_step_id"])
                end = positions.get(rule["to_step_id"])
                if start is None or end is None or start > end or end > index:
                    raise PortalError(f"第 {index + 1} 步的第 {rule_index} 条循环只能选择本步及之前的连续步骤区间。")
                expanded_count += (end - start + 1) * (rule["count"] - 1)
        if expanded_count > POLLING_WORK_ORDER_MAX_EXPANDED_STEPS:
            raise PortalError(f"展开后的单次工单步骤不能超过 {POLLING_WORK_ORDER_MAX_EXPANDED_STEPS} 条。")
        return steps

    @staticmethod
    def _expanded_steps(steps: list[dict]) -> list[dict]:
        positions = {str(step.get("step_id") or ""): index for index, step in enumerate(steps)}
        expanded: list[dict] = []
        rule_number = 0
        for index, step in enumerate(steps):
            expanded.append({**copy.deepcopy(step), "source_step_index": index + 1, "repeat_round": 0})
            for rule in step.get("repeat_rules") or []:
                rule_number += 1
                start = positions[str(rule.get("from_step_id") or "")]
                end = positions[str(rule.get("to_step_id") or "")]
                for round_index in range(2, int(rule.get("count") or 0) + 1):
                    for source_index in range(start, end + 1):
                        expanded.append({
                            **copy.deepcopy(steps[source_index]),
                            "source_step_index": source_index + 1,
                            "repeat_round": round_index,
                            "repeat_rule_index": rule_number,
                        })
        return expanded

    def save_sop(self, payload: dict, *, actor_open_id: str = "") -> dict:
        payload = payload if isinstance(payload, dict) else {}
        work_type = _work_order_type(payload.get("work_type"))
        name = str(payload.get("name") or "").strip()
        scope = str(payload.get("scope") or "").strip().upper()
        if scope not in POLLING_SOP_SCOPES:
            raise PortalError("请在明确的单楼页面维护 SOP。")
        if not name or len(name) > 160:
            raise PortalError("SOP 名称不能为空且不能超过 160 个字符。")
        steps = self._normalized_steps(payload.get("steps"), work_type=work_type)
        sop_id = str(payload.get("sop_id") or "").strip() or uuid.uuid4().hex
        expected_version = int(payload.get("expected_version") or 0)
        with self._lock:
            existing = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id)
            if existing and expected_version != int(existing.get("version") or 0):
                raise PortalConflictError("SOP 已被其他用户修改，请刷新后重试。")
            if not existing and expected_version:
                raise PortalConflictError("SOP 版本已失效，请刷新后重试。")
            if existing and str(existing.get("scope") or "").strip().upper() not in {"", scope}:
                raise PortalConflictError("SOP 不能跨楼栋修改。")
            for item in self.list_sops(scope, work_type):
                if (
                    str(item.get("sop_id") or "") != sop_id
                    and str(item.get("scope") or "").strip().upper() == scope
                    and str(item.get("name") or "").strip().casefold() == name.casefold()
                ):
                    raise PortalConflictError("当前楼栋已存在同名 SOP。")
            now = self._now_text()
            sop = {
                **(existing or {}),
                "sop_id": sop_id,
                "work_type": work_type,
                "scope": scope,
                "name": name,
                "steps": steps,
                "attachments": copy.deepcopy((existing or {}).get("attachments") or []),
                "version": int((existing or {}).get("version") or 0) + 1,
                "created_at": str((existing or {}).get("created_at") or now),
                "created_by": str((existing or {}).get("created_by") or actor_open_id),
                "updated_at": now,
                "updated_by": str(actor_open_id or ""),
            }
            if work_type == "adjust":
                adjust_type = payload.get("adjust_sop_type")
                if adjust_type is None and existing and _stored_work_order_type(existing) == "adjust":
                    adjust_type = _adjust_sop_type(existing)
                sop["adjust_sop_type"] = _adjust_sop_type({"adjust_sop_type": adjust_type, "steps": steps})
                tokens = _adjust_cooling_sop_tokens(steps)
                if sop["adjust_sop_type"] == "cooling":
                    if not steps:
                        raise PortalError("制冷单元模式切换 SOP 至少需要一个有效步骤。")
                    if tokens - {"{{from}}"}:
                        raise PortalError("制冷单元模式切换 SOP 只允许使用 {{from}}，也可以不使用占位符。")
                elif tokens:
                    raise PortalError("普通设备调整 SOP 不能使用设备占位符。")
            else:
                sop.pop("adjust_sop_type", None)
            if existing and existing.get("_cloud_sync_blocked") == "name_conflict" and name.casefold() == str(existing.get("name") or "").strip().casefold():
                raise PortalConflictError("同名 SOP 已在多维存在，请先修改本地 SOP 名称。")
            sop.pop("_cloud_sync_error", None)
            sop.pop("_cloud_sync_blocked", None)
            if self.cloud:
                if existing and not str(existing.get("_cloud_record_id") or "").strip():
                    attachments = copy.deepcopy(sop["attachments"])
                    if len(attachments) > POLLING_SOP_MAX_FILES:
                        raise PortalError(f"每个 SOP 最多上传 {POLLING_SOP_MAX_FILES} 个附件。")
                    directory = self._sop_directory(sop_id)
                    total_size = 0
                    for attachment in attachments:
                        file_token = str(attachment.get("file_token") or "").strip()
                        if file_token:
                            if not re.fullmatch(r"[A-Za-z0-9_-]{8,256}", file_token):
                                raise PortalError("本地 SOP 飞书附件标识无效。")
                            size = int(attachment.get("size") or 0)
                            total_size += size
                            if size < 0 or size > POLLING_SOP_MAX_FILE_BYTES or total_size > POLLING_SOP_MAX_TOTAL_BYTES:
                                raise PortalError("本地 SOP 附件大小超限。")
                            continue
                        path = Path(str(attachment.get("path") or "")).resolve()
                        if not path.is_file() or not path.is_relative_to(directory):
                            raise PortalError(f"本地 SOP 附件不存在：{_safe_file_name(attachment.get('name'))}")
                        size = path.stat().st_size
                        total_size += size
                        if size > POLLING_SOP_MAX_FILE_BYTES or total_size > POLLING_SOP_MAX_TOTAL_BYTES:
                            raise PortalError("本地 SOP 附件大小超限。")
                        digest = _file_sha256(path)
                        if attachment.get("sha256") and str(attachment["sha256"]).lower() != digest:
                            raise PortalError("本地 SOP 附件校验失败。")
                        attachment.update(size=size, sha256=digest, file_token=self.cloud.upload_attachment(path, _safe_file_name(attachment.get("name"))))
                        self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, {**existing, "attachments": attachments})
                    sop["attachments"] = attachments
                sop = self.cloud.save_sop(
                    sop,
                    expected_version=expected_version,
                    allow_create=bool(existing),
                )
            self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, sop)
            self._sync_unstarted_work_order_limits(sop)
        return self._public_sop(sop)

    def _sync_unstarted_work_order_limits(self, sop: dict) -> None:
        settings_by_id = {
            str(step.get("step_id") or ""): (
                int(step.get("time_limit_seconds") or 0),
                self._step_photo_required(step),
                int(step.get("delay_reminder_minutes") or 0),
            )
            for step in sop.get("steps") or []
            if str(step.get("step_id") or "")
        }
        settings_by_index = {
            index: (
                int(step.get("time_limit_seconds") or 0),
                self._step_photo_required(step),
                int(step.get("delay_reminder_minutes") or 0),
            )
            for index, step in enumerate(sop.get("steps") or [], start=1)
        }
        for document in self.state_store.list_documents(POLLING_WORK_ORDER_NAMESPACE):
            group = document.get("payload") or {}
            if (
                not isinstance(group, dict)
                or str(group.get("state") or "") != "active"
                or str(group.get("sop_id") or "") != str(sop.get("sop_id") or "")
            ):
                continue
            steps = list(group.get("steps") or [])
            started_runs = {
                int(step.get("run_index") or 0)
                for step in steps
                if float(step.get("activated_at_ts") or 0) > 0
                or bool(step.get("operator_confirmation"))
                or bool(step.get("reviewer_confirmation"))
            }
            changed = False
            for step in steps:
                if int(step.get("run_index") or 0) in started_runs:
                    continue
                sop_step_id = str(step.get("sop_step_id") or "")
                settings = settings_by_id.get(sop_step_id) if sop_step_id else None
                if not sop_step_id:
                    settings = settings_by_index.get(int(step.get("step_index") or 0))
                if settings is not None:
                    limit, photo_required, reminder_minutes = settings
                    if int(step.get("time_limit_seconds") or 0) != limit:
                        step["time_limit_seconds"] = limit
                        changed = True
                    if self._step_photo_required(step) != photo_required:
                        step["photo_required"] = photo_required
                        changed = True
                    if int(step.get("delay_reminder_minutes") or 0) != reminder_minutes:
                        step["delay_reminder_minutes"] = reminder_minutes
                        changed = True
            if changed:
                group["steps"] = steps
                group["updated_at"] = self._now_text()
                self.state_store.put_document(
                    POLLING_WORK_ORDER_NAMESPACE,
                    str(group.get("target_record_id") or ""),
                    group,
                )

    def _sop_directory(self, sop_id: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,80}", str(sop_id or "")):
            raise PortalError("SOP ID 无效。")
        path = (self.sop_root / sop_id).resolve()
        if path == self.sop_root or not path.is_relative_to(self.sop_root):
            raise PortalError("SOP 附件路径无效。")
        return path

    def _ensure_local_attachment(self, sop: dict, attachment: dict) -> Path:
        directory = self._sop_directory(str(sop.get("sop_id") or ""))
        path = Path(str(attachment.get("path") or "")).resolve()
        if path.is_file() and path.is_relative_to(directory):
            return path
        if not self.cloud or not str(attachment.get("file_token") or "").strip():
            raise PortalNotFoundError("SOP 附件文件不存在。")
        expected_hash = str(attachment.get("sha256") or "")
        directory.mkdir(parents=True, exist_ok=True)
        if not path.is_relative_to(directory) or path == directory:
            path = (directory / f"{attachment.get('attachment_id')}_{_safe_file_name(attachment.get('name'))}").resolve()
        temporary = path.with_suffix(path.suffix + ".tmp")
        try:
            self.cloud.download_attachment(attachment, destination=temporary)
            if temporary.stat().st_size > POLLING_SOP_MAX_FILE_BYTES:
                raise PortalError("SOP 单个附件不能超过 200MB。")
            if expected_hash and _file_sha256(temporary) != expected_hash:
                raise PortalError("SOP 附件下载后校验失败。")
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)
        attachment["path"] = str(path)
        self.state_store.put_document(POLLING_SOP_NAMESPACE, str(sop.get("sop_id") or ""), sop)
        return path

    def add_sop_attachment(
        self,
        sop_id: str,
        *,
        file_name: str,
        content: bytes | BinaryIO,
        expected_version: int,
        actor_open_id: str = "",
    ) -> dict:
        if not content:
            raise PortalError("SOP 附件内容为空。")
        source = io.BytesIO(content) if isinstance(content, (bytes, bytearray)) else content
        with self._lock:
            local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id) or {}
            sop = self.get_sop(sop_id, public=False, refresh=bool(self.cloud and local.get("_cloud_record_id")))
            if int(expected_version or 0) != int(sop.get("version") or 0):
                raise PortalConflictError("SOP 已被修改，请刷新后重试。")
            attachments = list(sop.get("attachments") or [])
            if len(attachments) >= POLLING_SOP_MAX_FILES:
                raise PortalError(f"每个 SOP 最多上传 {POLLING_SOP_MAX_FILES} 个附件。")
            existing_bytes = sum(int(item.get("size") or 0) for item in attachments)
            attachment_id = uuid.uuid4().hex
            safe_name = _safe_file_name(file_name)
            directory = self._sop_directory(sop_id)
            directory.mkdir(parents=True, exist_ok=True)
            path = (directory / f"{attachment_id}_{safe_name}").resolve()
            if not path.is_relative_to(directory):
                raise PortalError("SOP 附件路径无效。")
            temporary = path.with_suffix(path.suffix + ".tmp")
            size, digest = 0, hashlib.sha256()
            try:
                with temporary.open("wb") as target:
                    while chunk := source.read(1024 * 1024):
                        size += len(chunk)
                        if size > POLLING_SOP_MAX_FILE_BYTES:
                            raise PortalError("SOP 单个附件不能超过 200MB。")
                        if size + existing_bytes > POLLING_SOP_MAX_TOTAL_BYTES:
                            raise PortalError("SOP 附件总大小不能超过 200MB。")
                        target.write(chunk)
                        digest.update(chunk)
                if not size:
                    raise PortalError("SOP 附件内容为空。")
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
            attachment = {
                "attachment_id": attachment_id,
                "name": safe_name,
                "size": size,
                "sha256": digest.hexdigest(),
                "path": str(path),
                "created_at": self._now_text(),
                "created_by": str(actor_open_id or ""),
            }
            if self.cloud and sop.get("_cloud_record_id"):
                try:
                    attachment["file_token"] = self.cloud.upload_attachment(path, safe_name)
                except Exception:
                    path.unlink(missing_ok=True)
                    raise
            attachments.append(attachment)
            sop.update(
                {
                    "attachments": attachments,
                    "version": int(sop.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "updated_by": str(actor_open_id or ""),
                }
            )
            if self.cloud and sop.get("_cloud_record_id"):
                try:
                    sop = self.cloud.save_sop(sop, expected_version=expected_version)
                except Exception:
                    path.unlink(missing_ok=True)
                    raise
            self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, sop)
        return self._public_sop(sop)

    def get_sop_attachment(self, sop_id: str, attachment_id: str) -> tuple[bytes, str]:
        path, name = self.get_sop_attachment_path(sop_id, attachment_id)
        return path.read_bytes(), name

    def get_sop_attachment_path(self, sop_id: str, attachment_id: str) -> tuple[Path, str]:
        sop = self.get_sop(sop_id, public=False)
        attachment = next(
            (
                item
                for item in sop.get("attachments") or []
                if str(item.get("attachment_id") or "") == str(attachment_id or "")
            ),
            None,
        )
        if not attachment:
            raise PortalNotFoundError("SOP 附件不存在。")
        path = self._ensure_local_attachment(sop, attachment)
        return path, str(attachment.get("name") or path.name)

    def delete_sop_attachment(
        self,
        sop_id: str,
        attachment_id: str,
        *,
        expected_version: int,
        actor_open_id: str = "",
    ) -> dict:
        with self._lock:
            local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id) or {}
            sop = self.get_sop(sop_id, public=False, refresh=bool(self.cloud and local.get("_cloud_record_id")))
            if int(expected_version or 0) != int(sop.get("version") or 0):
                raise PortalConflictError("SOP 已被修改，请刷新后重试。")
            attachments = list(sop.get("attachments") or [])
            attachment = next(
                (item for item in attachments if str(item.get("attachment_id") or "") == str(attachment_id or "")),
                None,
            )
            if not attachment:
                raise PortalNotFoundError("SOP 附件不存在。")
            path = Path(str(attachment.get("path") or "")).resolve()
            directory = self._sop_directory(sop_id)
            sop.update(
                {
                    "attachments": [item for item in attachments if item is not attachment],
                    "version": int(sop.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "updated_by": str(actor_open_id or ""),
                }
            )
            if self.cloud and sop.get("_cloud_record_id"):
                sop = self.cloud.save_sop(sop, expected_version=expected_version)
            self.state_store.put_document(POLLING_SOP_NAMESPACE, sop_id, sop)
            if path.is_relative_to(directory) and path.is_file():
                path.unlink()
        return self._public_sop(sop)

    def delete_sop(self, sop_id: str, *, expected_version: int) -> dict:
        with self._lock:
            local = self.state_store.get_document(POLLING_SOP_NAMESPACE, sop_id) or {}
            sop = self.get_sop(sop_id, public=False, refresh=bool(self.cloud and local.get("_cloud_record_id")))
            if int(expected_version or 0) != int(sop.get("version") or 0):
                raise PortalConflictError("SOP 已被修改，请刷新后重试。")
            if self.cloud and sop.get("_cloud_record_id"):
                self.cloud.delete_sop(sop)
            directory = self._sop_directory(sop_id)
            if directory.exists():
                shutil.rmtree(directory)
            self.state_store.delete_document(POLLING_SOP_NAMESPACE, sop_id)
        return {"deleted": True, "sop_id": sop_id}

    @staticmethod
    def _person_by_id(
        people: list[dict], record_id: str, *, allow_h_duty: bool = False
    ) -> dict:
        if allow_h_duty and str(record_id or "").strip() == POLLING_H_DUTY_RECORD_ID:
            return {
                "record_id": POLLING_H_DUTY_RECORD_ID,
                "name": "H楼值班账号",
                "open_id": str(BUILDING_OPEN_ID_MAP.get("H") or "").strip(),
                "employee_no": "",
                "building": "H楼",
                "position": "值班账号",
                "shift": "",
            }
        person = next(
            (
                item
                for item in people or []
                if str(item.get("record_id") or "").strip() == str(record_id or "").strip()
            ),
            None,
        )
        if not person:
            raise PortalError("所选人员已不在当前人员表，请重新选择。")
        result = {
            key: str(person.get(key) or "").strip()
            for key in ("record_id", "name", "open_id", "employee_no", "building", "position", "shift", "account_nature")
        }
        if person.get("can_receive_message") is False:
            result["open_id"] = ""
        return result

    def prepare_start(
        self,
        request_payload: dict,
        *,
        job_id: str,
        people: list[dict],
    ) -> dict:
        work_type = str(request_payload.get("work_type") or "").strip().lower()
        if (
            work_type not in WORK_ORDER_TYPES
            or str(request_payload.get("action") or "").strip().lower() != "start"
            or not _flag(request_payload.get("_web_action_request"))
        ):
            return {}
        if _flag(request_payload.get("polling_work_order_exempt")):
            return {"polling_work_order_exempt": True}
        sop = self.get_sop(
            str(request_payload.get("polling_sop_id") or ""),
            public=False,
            refresh=bool(self.cloud),
        )
        request_scope = str(request_payload.get("scope") or "").strip().upper()
        if request_scope not in POLLING_SOP_SCOPES or str(
            sop.get("scope") or ""
        ).strip().upper() != request_scope:
            raise PortalError("所选 SOP 不属于当前楼栋，请重新选择。")
        if _stored_work_order_type(sop) != work_type:
            raise PortalError("所选 SOP 不适用于当前工单类型，请重新选择。")
        sop_steps = [step for step in sop.get("steps") or [] if isinstance(step, dict)]
        adjust_tokens = _adjust_cooling_sop_tokens(sop_steps)
        has_adjust_cooling_step = work_type == "adjust" and _adjust_sop_type(sop) == "cooling"
        has_unsupported_placeholder = bool(adjust_tokens - ({"{{from}}"} if has_adjust_cooling_step else set()))
        if work_type in {"maintenance", "adjust"} and has_unsupported_placeholder:
            if work_type == "maintenance":
                raise PortalError("所选 SOP 包含轮巡设备指向占位符，不能用于维保工单。")
            raise PortalError("制冷单元模式切换 SOP 只允许使用 {{from}} 表示本次选择的制冷单元。")
        expected_version = int(request_payload.get("polling_sop_version") or 0)
        if expected_version != int(sop.get("version") or 0):
            raise PortalConflictError("所选 SOP 已修改，请重新选择。")
        if not sop.get("steps") or not sop.get("attachments"):
            raise PortalError("所选 SOP 缺少步骤或附件，不能用于发送开始。")
        normalized_runs: list[dict] = [{"run_index": 1, "label": _run_label(work_type, {})}]
        if has_adjust_cooling_step:
            runs = request_payload.get("polling_runs")
            runs = runs if isinstance(runs, list) else []
            run_count = int(request_payload.get("polling_run_count") or 0)
            run = runs[0] if len(runs) == 1 and isinstance(runs[0], dict) else {}
            from_mode = str(run.get("from_unit") or "").strip()
            to_mode = str(run.get("to_unit") or "").strip()
            cooling_unit = str(run.get("other_unit") or "").strip()
            if run_count != 1 or len(runs) != 1 or cooling_unit not in POLLING_UNITS:
                raise PortalError("请选择本次需要调整的 1#–6# 制冷单元。")
            if from_mode not in ADJUST_COOLING_MODES or to_mode not in ADJUST_COOLING_MODES:
                raise PortalError("请选择制冷单元当前运行模式和切换后运行模式。")
            if from_mode == to_mode:
                raise PortalError("制冷单元当前运行模式和切换后运行模式不能相同。")
            from_label = ADJUST_COOLING_MODES[from_mode]
            to_label = ADJUST_COOLING_MODES[to_mode]
            normalized_runs = [{
                "run_index": 1,
                "label": f"{cooling_unit}制冷单元由{from_label}指向{to_label}",
                "from_unit": from_mode,
                "to_unit": to_mode,
                "other_unit": cooling_unit,
            }]
        if work_type == "polling":
            runs = request_payload.get("polling_runs")
            runs = runs if isinstance(runs, list) else []
            run_count = int(request_payload.get("polling_run_count") or 0)
            if run_count not in range(1, 3) or len(runs) != run_count:
                raise PortalError("轮巡次数必须为 1–2 且与轮巡组合数量一致。")
            normalized_runs = []
            seen_pairs: set[tuple[str, str]] = set()
            used_units: set[str] = set()
            for index, item in enumerate(runs):
                item = item if isinstance(item, dict) else {}
                from_unit = str(item.get("from_unit") or "").strip()
                to_unit = str(item.get("to_unit") or "").strip()
                if from_unit not in POLLING_UNITS or to_unit not in POLLING_UNITS:
                    raise PortalError(f"第 {index + 1} 次轮巡设备必须从 1#–6# 中选择。")
                if from_unit == to_unit:
                    raise PortalError(f"第 {index + 1} 次轮巡的起点和终点不能相同。")
                group = _polling_unit_group(from_unit)
                if not group or to_unit not in group:
                    raise PortalError(
                        f"第 {index + 1} 次轮巡不能跨越 1#–3# 与 4#–6# 分组。"
                    )
                if from_unit in used_units or to_unit in used_units:
                    raise PortalError(
                        f"第 {index + 1} 次轮巡使用了前序工单已选择的设备编号。"
                    )
                pair = (from_unit, to_unit)
                if pair in seen_pairs:
                    raise PortalError("轮巡组合不能重复。")
                seen_pairs.add(pair)
                used_units.update((from_unit, to_unit))
                normalized_runs.append(
                    {
                        "run_index": index + 1,
                        "from_unit": from_unit,
                        "to_unit": to_unit,
                        "other_unit": next(
                            unit for unit in group if unit not in {from_unit, to_unit}
                        ),
                    }
                )
        operators = self._selected_operators(people, request_payload.get('polling_operator_record_ids'),
                                             request_payload.get('polling_operator_record_id'))
        operator = operators[0]
        reviewer = self._person_by_id(
            people,
            str(request_payload.get("polling_reviewer_record_id") or ""),
            allow_h_duty=True,
        )
        if any(
            operator["record_id"] == reviewer["record_id"]
            or (
                operator.get("open_id")
                and operator.get("open_id") == reviewer.get("open_id")
            )
            for operator in operators
        ):
            raise PortalError("操作人和现场审核人不能是同一人。")
        prepared_steps = self._expanded_steps(sop.get("steps") or [])
        if len(prepared_steps) * len(normalized_runs) > POLLING_WORK_ORDER_MAX_EXPANDED_STEPS:
            raise PortalError(f"本次工单展开后的总步骤不能超过 {POLLING_WORK_ORDER_MAX_EXPANDED_STEPS} 条。")
        pending_root = (self.work_order_root / "pending").resolve()
        staging = (pending_root / re.sub(r"[^A-Za-z0-9_-]", "_", job_id)).resolve()
        if staging == pending_root or not staging.is_relative_to(pending_root):
            raise PortalError("工单附件暂存路径无效。")
        staging.mkdir(parents=True, exist_ok=True)
        snapshot_attachments: list[dict] = []
        for attachment in sop.get("attachments") or []:
            source = self._ensure_local_attachment(sop, attachment)
            target = (staging / f"{attachment.get('attachment_id')}_{_safe_file_name(attachment.get('name'))}").resolve()
            if not target.is_relative_to(staging):
                raise PortalError("工单附件暂存路径无效。")
            if not target.is_file() or _file_sha256(target) != str(attachment.get("sha256") or ""):
                shutil.copy2(source, target)
            snapshot_attachments.append(
                {
                    "attachment_id": str(attachment.get("attachment_id") or ""),
                    "name": str(attachment.get("name") or target.name),
                    "size": int(attachment.get("size") or target.stat().st_size),
                    "sha256": str(attachment.get("sha256") or _file_sha256(target)),
                    "staged_path": str(target),
                }
            )
        if has_adjust_cooling_step:
            unit_text = f"{normalized_runs[0]['other_unit']}制冷单元"
            for step in prepared_steps:
                step["content"] = str(step.get("content") or "").replace(
                    "{{from}}", unit_text
                )
        return {
            "polling_work_order_required": True,
            "polling_work_order_spec": {
                "work_type": work_type,
                "sop_id": str(sop.get("sop_id") or ""),
                "sop_version": int(sop.get("version") or 0),
                "sop_name": str(sop.get("name") or ""),
                "scope": request_scope,
                "steps": prepared_steps,
                "attachments": snapshot_attachments,
                "runs": normalized_runs,
                "operator": operator,
                "operators": operators,
                "reviewer": reviewer,
                "initiator_open_id": str(request_payload.get("_auth_open_id") or ""),
                "initiator_name": str(request_payload.get("_auth_user_name") or ""),
            },
            "polling_operator_name": '、'.join(person['name'] for person in operators),
            "polling_reviewer_name": reviewer["name"],
        }

    @staticmethod
    def _selected_operators(people, record_ids, legacy_id=''):
        from .portal_service import PortalError
        ids = record_ids if record_ids is not None else [legacy_id] if legacy_id else []
        if not isinstance(ids, list) or not 1 <= len(ids) <= 100 or any(not isinstance(rid, str) or not rid for rid in ids):
            raise PortalError('请选择至少一位操作人。')
        operators = [PollingWorkOrderService._person_by_id(people, rid) for rid in dict.fromkeys(ids)]
        seen = set()
        for person in operators:
            identity = person.get('open_id') or person['record_id']
            if identity in seen:
                raise PortalError('操作人存在重复飞书身份，请核对人员。')
            seen.add(identity)
        return operators

    @staticmethod
    def operators(group):
        return group.get('operators') or [group.get('operator') or {}]

    @staticmethod
    def link_recipients(group: dict):
        for i, person in enumerate(PollingWorkOrderService.operators(group)):
            yield "operator", ("operator" if i == 0 else "operator:" + person["record_id"]), person
        yield "reviewer", "reviewer", group.get("reviewer") or {}

    @staticmethod
    def operator_names(group):
        return '、'.join(str(person.get('name') or '') for person in PollingWorkOrderService.operators(group))

    def _secret(self) -> bytes:
        with self._lock:
            document = self.state_store.get_document(
                POLLING_WORK_ORDER_SECRET_NAMESPACE,
                POLLING_WORK_ORDER_SECRET_KEY,
            ) or {}
            encoded = str(document.get("secret") or "").strip()
            if not encoded:
                encoded = secrets.token_urlsafe(48)
                self.state_store.put_document(
                    POLLING_WORK_ORDER_SECRET_NAMESPACE,
                    POLLING_WORK_ORDER_SECRET_KEY,
                    {"secret": encoded, "created_at": self._now_text()},
                )
            return encoded.encode("utf-8")

    def role_token(self, target_record_id: str, role: str, *, binding_id: str | None = None) -> str:
        payload = f"{target_record_id}.{role}"
        if binding_id is None:
            group = self.state_store.get_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id) or {}
            binding_id = str(group.get("binding_id") or "")
        signed = f"{payload}.{binding_id}" if binding_id else payload
        signature = base64.urlsafe_b64encode(
            hmac.new(self._secret(), signed.encode("utf-8"), hashlib.sha256).digest()
        ).decode("ascii").rstrip("=")
        return f"{payload}.{signature}"

    def _resolve_token(self, token: str) -> tuple[dict, str]:
        parts = str(token or "").strip().rsplit(".", 2)
        if len(parts) != 3 or parts[1] not in {"operator", "reviewer"}:
            raise PollingWorkOrderTokenError("工单链接无效或已失效。")
        target_record_id, role, _signature = parts
        expected = self.role_token(target_record_id, role)
        if not hmac.compare_digest(expected, str(token or "").strip()):
            raise PollingWorkOrderTokenError("工单链接无效或已失效。")
        group = self.get_group(target_record_id)
        if str(group.get("state") or "") in {"cancelled", "stopped", "binding_pending"}:
            raise PollingWorkOrderTokenError("该工单链接已失效。")
        token_hash = hashlib.sha256(str(token).encode("utf-8")).hexdigest()
        if not hmac.compare_digest(
            token_hash,
            str((group.get("token_hashes") or {}).get(role) or ""),
        ):
            raise PollingWorkOrderTokenError("工单链接无效或已失效。")
        return group, role

    def get_group(self, target_record_id: str) -> dict:
        group = self.state_store.get_document(
            POLLING_WORK_ORDER_NAMESPACE,
            str(target_record_id or "").strip(),
        )
        if not isinstance(group, dict):
            raise PortalNotFoundError("工单不存在。")
        return copy.deepcopy(group)

    @staticmethod
    def end_delay_status(group: dict, *, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        reminders = [
            step.get("delay_reminder") or {}
            for step in group.get("steps") or []
            if isinstance(step, dict) and int(step.get("delay_reminder_minutes") or 0) > 0
        ]
        missing = any(float(item.get("due_at_ts") or 0) <= 0 for item in reminders)
        latest_due = max((float(item.get("due_at_ts") or 0) for item in reminders), default=0.0)
        return {
            "enabled": bool(reminders),
            "ready": not missing and latest_due <= now,
            "missing_completion": missing,
            "due_at_ts": latest_due,
            "remaining_seconds": max(0, int(math.ceil(latest_due - now))),
        }

    def process_due_reminders(self, *, started_at: float, send_text, now: float | None = None) -> dict:
        now = time.time() if now is None else now
        jobs: list[tuple[str, str, str, str, str, str]] = []
        skipped = 0
        for document in self.state_store.list_documents(POLLING_WORK_ORDER_NAMESPACE):
            group_id = str(document.get("key") or "")
            if not group_id:
                continue
            snapshot = document.get('payload') or {}
            reminders = [step.get('delay_reminder') for step in snapshot.get('steps') or [] if isinstance(step, dict)]
            if snapshot.get('state') in {'cancelled', 'stopped'} or not any(
                isinstance(reminder, dict) and reminder.get('state') == 'pending'
                and 0 < float(reminder.get('due_at_ts') or 0) <= now for reminder in reminders
            ):
                continue
            with self._lock:
                try:
                    group = self.get_group(group_id)
                except PortalNotFoundError:
                    continue
                if str(group.get("state") or "") in {"cancelled", "stopped"}:
                    continue
                changed = False
                for step in group.get("steps") or []:
                    reminder = step.get("delay_reminder") if isinstance(step, dict) else None
                    if not isinstance(reminder, dict) or reminder.get("state") != "pending":
                        continue
                    due_at = float(reminder.get("due_at_ts") or 0)
                    if due_at <= 0 or due_at > now:
                        continue
                    if due_at <= started_at:
                        reminder["state"] = "skipped_offline"
                        changed = True
                        skipped += 1
                        continue
                    if float(reminder.get("next_retry_at_ts") or 0) > now:
                        continue
                    operator_open_ids = [str(person.get('open_id') or '').strip() for person in self.operators(group)]
                    reviewer_open_id = str((group.get("reviewer") or {}).get("open_id") or "").strip()
                    recipients = list(dict.fromkeys(filter(None, (
                        *operator_open_ids,
                        reviewer_open_id,
                        str(BUILDING_OPEN_ID_MAP.get(str(group.get("scope") or "").upper()) or "").strip(),
                    ))))
                    if not recipients:
                        reminder["state"] = "skipped_no_recipient"
                        changed = True
                        skipped += 1
                        continue
                    if not reminder.get("recipient_open_ids"):
                        reminder["recipient_open_ids"] = recipients
                        changed = True
                    completed_at = dt.datetime.fromtimestamp(float(reminder.get("completed_at_ts") or 0)).strftime("%Y-%m-%d %H:%M:%S")
                    due_text = dt.datetime.fromtimestamp(due_at).strftime("%Y-%m-%d %H:%M:%S")
                    message_lines = (
                        "【SOP 步骤延时到点提醒】",
                        f"通告：{group.get('title') or '-'}",
                        f"楼栋：{group.get('scope') or '-'}",
                        f"SOP：{group.get('sop_name') or '-'}",
                        f"工单：{step.get('run_label') or '-'}",
                        f"步骤 {step.get('step_index') or '-'}：{str(step.get('content') or '')[:500]}",
                        f"完成时间：{completed_at}",
                        f"延时终点：{due_text}",
                    )
                    sent = set(reminder.get("sent_open_ids") or [])
                    failed_ids = set(reminder.get("failed_open_ids") or [])
                    for open_id in recipients:
                        if open_id not in sent and open_id not in failed_ids:
                            role_link = (
                                f"操作人工单：{group.get('operator_link') or '工单链接尚未生成。'}"
                                if open_id in operator_open_ids
                                else f"现场审核人工单：{group.get('reviewer_link') or '工单链接尚未生成。'}"
                                if open_id == reviewer_open_id
                                else ""
                            )
                            message = "\n".join(filter(None, (
                                *message_lines,
                                role_link,
                                "该步骤的延时时间已到，请核对后续操作。",
                            )))
                            message_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"clipflow:sop-delay:{reminder.get('reminder_id')}:{open_id}"))
                            jobs.append((group_id, str(step.get("step_key") or ""), str(reminder.get("reminder_id") or ""), open_id, message_uuid, message))
                if changed:
                    self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, group_id, group)
        sent_count = 0
        failed = 0
        for group_id, step_key, reminder_id, open_id, message_uuid, message in jobs:
            with self._lock:
                group = self.get_group(group_id)
                step = next((item for item in group.get("steps") or [] if item.get("step_key") == step_key), None)
                reminder = step.get("delay_reminder") if isinstance(step, dict) else None
                if group.get("state") in {"cancelled", "stopped"} or not isinstance(reminder, dict) or reminder.get("reminder_id") != reminder_id or reminder.get("state") != "pending" or open_id in (reminder.get("sent_open_ids") or []):
                    continue
            try:
                ok, error, _results = send_text(message, [open_id], message_uuid=message_uuid)
            except Exception as exc:
                ok, error = False, str(exc)
            with self._lock:
                group = self.get_group(group_id)
                step = next((item for item in group.get("steps") or [] if item.get("step_key") == step_key), None)
                reminder = step.get("delay_reminder") if isinstance(step, dict) else None
                if not isinstance(reminder, dict) or reminder.get("reminder_id") != reminder_id:
                    continue
                if ok:
                    reminder["sent_open_ids"] = list(dict.fromkeys([*(reminder.get("sent_open_ids") or []), open_id]))
                    sent_count += 1
                else:
                    reminder["last_error"] = str(error or "飞书发送失败")
                    failed += 1
                attempts = dict(reminder.get("attempts_by_open_id") or {})
                attempts[open_id] = int(attempts.get(open_id) or 0) + 1
                reminder["attempts_by_open_id"] = attempts
                if not ok and attempts[open_id] >= 3:
                    reminder["failed_open_ids"] = list(dict.fromkeys([*(reminder.get("failed_open_ids") or []), open_id]))
                done = set(reminder.get("sent_open_ids") or []) | set(reminder.get("failed_open_ids") or [])
                if set(reminder.get("recipient_open_ids") or []).issubset(done):
                    reminder["state"] = "failed" if reminder.get("failed_open_ids") else "sent"
                elif not ok:
                    reminder["next_retry_at_ts"] = now + min(120, 30 * attempts[open_id])
                self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, group_id, group)
        return {"sent": sent_count, "failed": failed, "skipped": skipped}

    def validate_group_token(self, token: str, target_record_id: str) -> None:
        group, _role = self._resolve_token(token)
        if str(group.get("target_record_id") or "") != str(
            target_record_id or ""
        ).strip():
            raise PollingWorkOrderTokenError("工单链接无效或已失效。")

    def _group_directory(self, target_record_id: str) -> Path:
        directory_name = hashlib.sha256(
            str(target_record_id or "").strip().encode("utf-8")
        ).hexdigest()[:24]
        groups_root = (self.work_order_root / "groups").resolve()
        directory = (groups_root / directory_name).resolve()
        if directory == groups_root or not directory.is_relative_to(groups_root):
            raise PortalError("工单附件路径无效。")
        return directory

    def _group_storage_directory(self, group: dict) -> Path:
        return self._group_directory(str(group.get("storage_key") or group.get("target_record_id") or ""))

    def management_status(self, group: dict) -> dict:
        runs = []
        for index, run in enumerate(group.get("runs") or [], 1):
            steps = [step for step in group.get("steps") or [] if step.get("run_index") == index]
            completed = sum(self._step_done(step) for step in steps)
            started = any(step.get("activated_at_ts") or step.get("operator_confirmation")
                          or step.get("reviewer_confirmation") or step.get("photos") for step in steps)
            runs.append({**run, "started": bool(started), "completed_steps": completed, "step_count": len(steps)})
        return {"version": group.get("version"), "sop_id": group.get("sop_id"),
                "sop_version": group.get("sop_version"), "runs": runs,
                "operator_record_ids": [person.get("record_id") for person in self.operators(group) if person.get("record_id")],
                "reviewer_record_id": (group.get("reviewer") or {}).get("record_id"),
                "cancel_reason": group.get("cancel_reason", "")}

    @staticmethod
    def _run_identity(run: dict) -> tuple:
        return tuple(str(run.get(key) or "") for key in ("from_unit", "to_unit", "other_unit"))

    def _preserve_polling_runs(self, existing: dict, group: dict, directory: Path, discard_progress: bool) -> None:
        old_runs = self.management_status(existing)["runs"]
        same_sop = (existing.get("sop_id"), existing.get("sop_version")) == (group.get("sop_id"), group.get("sop_version"))
        old_steps = existing.get("steps") or []
        matched = {}
        for new_index, run in enumerate(group["runs"], 1):
            if same_sop:
                for old_index, previous in enumerate(old_runs, 1):
                    if self._run_identity(run) == self._run_identity(previous):
                        matched[old_index] = new_index
                        break
        if not discard_progress and any(run["started"] and index not in matched for index, run in enumerate(old_runs, 1)):
            raise PortalConflictError("修改或移除已办理的工单需要确认将该工单原进度归档，其他未改动工单仍保留。")
        old_photo_root = (self._group_storage_directory(existing) / "photos").resolve()
        for old_index, new_index in matched.items():
            previous_run = old_runs[old_index - 1]
            if previous_run["started"]:
                for role, previous_names, current_names in (
                    ("operator", [p.get("name", "") for p in self.operators(existing)], [p.get("name", "") for p in self.operators(group)]),
                    ("reviewer", [(existing.get("reviewer") or {}).get("name", "")], [(group.get("reviewer") or {}).get("name", "")]),
                ):
                    key = f"execution_{role}_names"
                    names = previous_run.get(key) or previous_names
                    if previous_run["completed_steps"] < previous_run["step_count"]:
                        names = [*names, *current_names]
                    group["runs"][new_index - 1][key] = list(dict.fromkeys(name for name in names if name))
            for old in (step for step in old_steps if step.get("run_index") == old_index):
                new = next((step for step in group["steps"] if step["run_index"] == new_index and step["step_index"] == old["step_index"]), None)
                if new is None or new["content"] != old["content"]:
                    raise PortalConflictError("原工单步骤已变化，请重新选择工单版本。")
                for key in ("activated_at_ts", "operator_confirmation", "reviewer_confirmation", "delay_reminder", "photos"):
                    if key in old:
                        new[key] = copy.deepcopy(old[key])
                for photo in new.get("photos") or []:
                    source = Path(str(photo.get("path") or "")).resolve()
                    if not source.is_relative_to(old_photo_root) or not source.is_file():
                        raise PortalError("原工单照片暂不可用，请恢复后再修改。")
                    target = directory / "photos" / source.relative_to(old_photo_root)
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(source, target)
                    photo["path"] = str(target)
        selected = matched.get(self._selected_run_index(existing, old_steps), 0)
        remaining = [step for step in group["steps"] if not self._step_done(step)]
        selected_steps = [step for step in remaining if step["run_index"] == selected]
        if selected_steps:
            group["selected_run_index"] = selected
            group["selected_by_role"] = existing.get("selected_by_role", "")
        group["current_index"] = (selected_steps or remaining)[0]["global_index"] if remaining else len(group["steps"])
        if not remaining:
            group["binding_next_state"] = "upload_pending"

    def create_group(
        self,
        prepared: dict,
        *,
        target_record_id: str,
        title: str,
        public_base_url: str,
        public_relay: bool = False,
        replace_binding: str | None = None,
        binding_id: str = "",
        binding_request: str = "",
        expected_version: int | None = None,
        preserve_progress: bool = False,
        discard_progress: bool = False,
    ) -> dict:
        target_record_id = str(target_record_id or "").strip()
        spec = prepared.get("polling_work_order_spec")
        if not prepared.get("polling_work_order_required") or not isinstance(spec, dict):
            return {}
        work_type = _work_order_type(spec.get("work_type"))
        with self._lock:
            existing = self.state_store.get_document(
                POLLING_WORK_ORDER_NAMESPACE, target_record_id
            )
            if isinstance(existing, dict) and replace_binding is None:
                return self.group_with_links(existing, public_base_url)
            if replace_binding is not None:
                if not binding_id or str((existing or {}).get("binding_id") or "") != replace_binding:
                    raise PortalConflictError("工单关联已变化，请刷新核对。")
                if self.state_store.get_document(POLLING_WORK_ORDER_SUPERSEDED, binding_id):
                    raise PortalConflictError("该重新绑定请求已处理，请刷新核对。")
                if existing and expected_version is not None and int(existing.get("version") or 0) != expected_version:
                    raise PortalConflictError("工单办理进度已变化，请刷新后重新编辑。")
                if existing and existing.get("state") not in {"active", "upload_pending", "completed"} and not (
                    existing.get("state") == "cancelled" and existing.get("cancel_reason") == "manual_unbound" and work_type == "polling"
                ):
                    raise PortalConflictError("当前工单暂不能重新绑定，请先刷新办理状态。")
            directory = self._group_directory(target_record_id + (":" + binding_id if binding_id else ""))
            directory.mkdir(parents=True, exist_ok=True)
            attachments: list[dict] = []
            seen_hashes: set[str] = set()
            pending_root = (self.work_order_root / "pending").resolve()
            staging_directories: set[Path] = set()
            for item in spec.get("attachments") or []:
                digest = str(item.get("sha256") or "").strip()
                if digest in seen_hashes:
                    continue
                source = Path(str(item.get("staged_path") or "")).resolve()
                if not source.is_file() or not source.is_relative_to(pending_root):
                    raise PortalError(f"工单附件暂存文件不存在：{item.get('name') or '-'}")
                staging_directories.add(source.parent)
                target = (directory / f"{item.get('attachment_id')}_{_safe_file_name(item.get('name'))}").resolve()
                if not target.is_relative_to(directory):
                    raise PortalError("工单附件路径无效。")
                if not target.is_file() or _file_sha256(target) != digest:
                    shutil.copy2(source, target)
                attachments.append(
                    {
                        "attachment_id": str(item.get("attachment_id") or ""),
                        "name": str(item.get("name") or target.name),
                        "size": int(item.get("size") or target.stat().st_size),
                        "sha256": digest or _file_sha256(target),
                        "path": str(target),
                    }
                )
                seen_hashes.add(digest)
            flattened: list[dict] = []
            runs = list(spec.get("runs") or [])
            for run_index, run in enumerate(runs, start=1):
                run_label = _run_label(work_type, run)
                for step_index, template_step in enumerate(spec.get("steps") or [], start=1):
                    content = str(template_step.get("content") or "")
                    content = content.replace("{{from}}", str(run.get("from_unit") or ""))
                    content = content.replace("{{to}}", str(run.get("to_unit") or ""))
                    content = content.replace("{{other}}", str(run.get("other_unit") or ""))
                    if int(template_step.get("repeat_round") or 0) > 0:
                        content += f"（第{template_step['repeat_rule_index']}组循环第{template_step['repeat_round']}遍，原第{template_step['source_step_index']}步）"
                    flattened.append(
                        {
                            "step_key": f"{run_index}:{step_index}",
                            "sop_step_id": str(template_step.get("step_id") or ""),
                            "global_index": len(flattened),
                            "run_index": run_index,
                            "run_count": len(runs),
                            "run_label": run_label,
                            "step_index": step_index,
                            "step_count": len(spec.get("steps") or []),
                            "content": content,
                            "source_step_index": int(template_step.get("source_step_index") or step_index),
                            "repeat_round": int(template_step.get("repeat_round") or 0),
                            "operator_required": bool(template_step.get("operator_required")),
                            "reviewer_required": bool(template_step.get("reviewer_required")),
                            "photo_required": self._step_photo_required(template_step),
                            "time_limit_seconds": int(
                                template_step.get("time_limit_seconds") or 0
                            ),
                            "delay_reminder_minutes": int(
                                template_step.get("delay_reminder_minutes") or 0
                            ),
                            "activated_at_ts": 0.0,
                            "photos": [],
                            "operator_confirmation": {},
                            "reviewer_confirmation": {},
                        }
                    )
            operator_token = self.role_token(target_record_id, "operator", binding_id=binding_id)
            reviewer_token = self.role_token(target_record_id, "reviewer", binding_id=binding_id)
            now = self._now_text()
            group = {
                "group_id": target_record_id,
                "target_record_id": target_record_id,
                "work_type": work_type,
                "notice_type": {"maintenance": "维保通告", "adjust": "设备调整", "polling": "设备轮巡"}[work_type],
                "title": str(title or target_record_id),
                "sop_id": str(spec.get("sop_id") or ""),
                "sop_version": int(spec.get("sop_version") or 0),
                "sop_name": str(spec.get("sop_name") or ""),
                "scope": str(spec.get("scope") or "").strip().upper(),
                "runs": runs,
                "steps": flattened,
                "attachments": attachments,
                "operator": copy.deepcopy(spec.get("operator") or {}),
                "operators": copy.deepcopy(self.operators(spec)),
                "reviewer": copy.deepcopy(spec.get("reviewer") or {}),
                "initiator_open_id": str(spec.get("initiator_open_id") or ""),
                "initiator_name": str(spec.get("initiator_name") or ""),
                "token_hashes": {
                    "operator": hashlib.sha256(operator_token.encode("utf-8")).hexdigest(),
                    "reviewer": hashlib.sha256(reviewer_token.encode("utf-8")).hexdigest(),
                },
                "current_index": 0,
                "selected_run_index": 0,
                "selected_by_role": "",
                "version": 1,
                "state": "active",
                "uploaded_file_tokens": [],
                "last_error": "",
                "notifications": {},
                "created_at": now,
                "updated_at": now,
            }
            relay_mode = str(
                prepared.get("polling_work_order_mode") or ""
            ).strip()
            if relay_mode not in {"public_service", "public_relay", "local", "local_fallback"}:
                relay_mode = "public_relay" if public_relay else "local"
            group["relay"] = {
                "mode": relay_mode,
                "fallback_reason": str(
                    prepared.get("polling_work_order_fallback_reason") or ""
                ),
                "relay_checked_at": float(
                    prepared.get("polling_work_order_relay_checked_at") or 0
                ),
                "relay_url": str(
                    prepared.get("polling_work_order_relay_url") or ""
                ),
            }
            if public_relay:
                group["relay"]["registration_state"] = "registration_pending"
            if replace_binding is None:
                self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
            else:
                existing = existing or {}
                if preserve_progress and existing.get("state") in {"active", "upload_pending", "completed"}:
                    self._preserve_polling_runs(existing, group, directory, discard_progress)
                generated = set(existing.get("uploaded_file_tokens") or [])
                for key in ("uploaded_by_sha256", "uploaded_step_attachment_by_sha256"):
                    generated.update((existing.get(key) or {}).values())
                group.update(binding_id=binding_id, binding_request=binding_request, storage_key=target_record_id + ":" + binding_id,
                             version=int(existing.get("version") or 0) + 1, state="binding_pending",
                             binding_cleanup_tokens=sorted(generated))
                documents = {(POLLING_WORK_ORDER_NAMESPACE, target_record_id): group}
                if existing:
                    documents[(POLLING_WORK_ORDER_SUPERSEDED, binding_id)] = existing
                self.state_store.put_documents_atomic(documents)
            for staging in staging_directories:
                if staging.parent == pending_root and staging.is_dir():
                    shutil.rmtree(staging)
        return self.group_with_links(group, public_base_url)

    def group_with_links(self, group: dict, public_base_url: str) -> dict:
        result = copy.deepcopy(group or {})
        relay = result.get("relay") if isinstance(result.get("relay"), dict) else {}
        relay.pop("management_token", None)
        relay.pop("link_credentials", None)
        result["relay"] = relay
        if group.get("state") in {"cancelled", "stopped", "binding_pending"}:
            return {**result, "operator_link": "", "reviewer_link": ""}
        if str(relay.get("mode") or "") in {"public_service", "public_relay"}:
            if str(relay.get("registration_state") or "") == "registered":
                for key in ('operator_link','reviewer_link'):
                    result[key]=relay[key]=public_link_with_configured_port(relay.get(key),str(relay.get('relay_url') or ''))
            else:
                result["operator_link"] = ""
                result["reviewer_link"] = ""
            return result
        base = str(public_base_url or "").rstrip("/")
        if base:
            target_id, binding_id = str(group.get("target_record_id") or ""), str(group.get("binding_id") or "")
            for role in ("operator", "reviewer"):
                token = self.role_token(target_id, role, binding_id=binding_id)
                result[f"{role}_link"] = f"{base}/polling-work-order?token={quote(token, safe='')}"
        return result

    @staticmethod
    def _step_public(step: dict, current_index: int) -> dict:
        result = copy.deepcopy(step)
        result.pop("delay_reminder_minutes", None)
        result.pop("delay_reminder", None)
        result.pop("source_step_index", None)
        result.pop("repeat_round", None)
        result.pop("repeat_rule_index", None)
        result["photo_required"] = PollingWorkOrderService._step_photo_required(result)
        index = int(result.get("global_index") or 0)
        result["position"] = "current" if index == current_index else "previous" if index < current_index else "next"
        result["operator_confirmed"] = bool(result.pop("operator_confirmation", {}))
        result["reviewer_confirmed"] = bool(result.pop("reviewer_confirmation", {}))
        activated_at = float(result.get("activated_at_ts") or 0)
        time_limit = int(result.get("time_limit_seconds") or 0)
        timer_started = bool(activated_at > 0 or time_limit <= 0)
        available_at = activated_at + time_limit if timer_started else 0
        result["timer_started"] = timer_started
        result["confirm_available_at"] = available_at
        result["remaining_seconds"] = max(
            0,
            time_limit
            if not timer_started
            else int(math.ceil(available_at - time.time())),
        )
        result["photos"] = [
            {
                key: value
                for key, value in photo.items()
                if key not in {"path"}
            }
            for photo in result.get("photos") or []
            if isinstance(photo, dict)
        ]
        return result

    @staticmethod
    def pending_confirmation_roles(group: dict) -> set[str]:
        if group.get("state") != "active":
            return set()
        return {
            role for role in ("operator", "reviewer")
            if any(step.get(f"{role}_required") and not step.get(f"{role}_confirmation")
                   for step in group.get("steps") or [])
        }

    @staticmethod
    def _step_done(step: dict) -> bool:
        return (
            not step.get("operator_required")
            or bool(step.get("operator_confirmation"))
        ) and (
            not step.get("reviewer_required")
            or bool(step.get("reviewer_confirmation"))
        )

    @staticmethod
    def _step_photo_required(step: dict) -> bool:
        return True if "photo_required" not in step else _flag(step.get("photo_required"))

    def _step_has_local_photo(self, group: dict, step: dict) -> bool:
        photo_root = (
            self._group_storage_directory(group)
            / "photos"
        ).resolve()
        return any(
            path.is_file() and path.is_relative_to(photo_root)
            for photo in step.get("photos") or []
            if isinstance(photo, dict)
            for path in [Path(str(photo.get("path") or "")).resolve()]
        )

    @staticmethod
    def _workbook_output_name(group: dict) -> str:
        work_type = _stored_work_order_type(group)
        scope = str(group.get("scope") or "").strip().upper()
        if scope == "110":
            building = "110站"
        elif scope in POLLING_SOP_SCOPES:
            building = f"{scope}楼"
        else:
            match = re.search(r"(110站|[ABCDEH]楼)", str(group.get("title") or ""))
            building = match.group(1) if match else "园区"
        confirmed_times = [
            str((step.get(key) or {}).get("confirmed_at") or "").strip()
            for step in group.get("steps") or []
            if isinstance(step, dict)
            for key in ("operator_confirmation", "reviewer_confirmation")
            if str((step.get(key) or {}).get("confirmed_at") or "").strip()
        ]
        date_text = (max(confirmed_times) if confirmed_times else str(group.get("updated_at") or ""))[:10]
        try:
            completed_date = dt.date.fromisoformat(date_text)
        except ValueError:
            completed_date = dt.date.today()
        prefix = (
            f"{building}{completed_date.year}年{completed_date.month}月"
            f"{completed_date.day}日-"
        )
        direction = ""
        if work_type == "polling":
            runs = [item for item in group.get("runs") or [] if isinstance(item, dict)]
            if len(runs) == 1:
                direction = f"{runs[0].get('from_unit') or ''}轮巡至{runs[0].get('to_unit') or ''}"
            else:
                direction = (
                    "".join(str(item.get("from_unit") or "") for item in runs)
                    + "轮巡至"
                    + "".join(str(item.get("to_unit") or "") for item in runs)
                )
        tail = (
            (f"-{direction}" if direction else "")
            + "-操作人-"
            f"{_safe_file_name(PollingWorkOrderService.operator_names(group) or '未填写')[:32]}-"
            f"审核人-{_safe_file_name((group.get('reviewer') or {}).get('name') or '未填写')[:32]}-"
            "操作记录"
        )
        sop_name = _safe_file_name(
            group.get("sop_name")
            or ({"maintenance": "维保SOP", "adjust": "设备调整SOP"}.get(work_type, "轮巡SOP"))
        )
        sop_name = sop_name[: max(1, 155 - len(prefix) - len(tail))]
        return f"{prefix}{sop_name}{tail}.xlsx"

    @classmethod
    def _selected_run_index(cls, group: dict, steps: list[dict]) -> int:
        selected = int(group.get("selected_run_index") or 0)
        if selected > 0 or "selected_run_index" in group:
            return selected
        current_index = int(group.get("current_index") or 0)
        if str(group.get("state") or "") != "active" or not 0 <= current_index < len(steps):
            return 0
        step = steps[current_index]
        if (
            float(step.get("activated_at_ts") or 0) > 0
            or bool(step.get("operator_confirmation"))
            or bool(step.get("reviewer_confirmation"))
        ):
            return int(step.get("run_index") or 0)
        return 0

    def session(self, token: str) -> dict:
        group, role = self._resolve_token(token)
        steps = list(group.get("steps") or [])
        current_index = int(group.get("current_index") or 0)
        selected_run_index = self._selected_run_index(group, steps)
        run_indexes = [
            index
            for index, step in enumerate(steps)
            if int(step.get("run_index") or 0) == selected_run_index
        ]
        incomplete_indexes = [index for index in run_indexes if not self._step_done(steps[index])]
        if selected_run_index and not incomplete_indexes:
            selected_run_index = 0
        current = (
            current_index
            if current_index in incomplete_indexes
            else incomplete_indexes[0]
            if incomplete_indexes
            else 0
        )
        position = run_indexes.index(current) if current in run_indexes else 0
        visible_indexes = run_indexes[max(0, position - 1) : position + 2] if selected_run_index else []
        public_steps = [
            self._step_public(
                steps[index], int(group.get("current_index") or 0)
            )
            for index in visible_indexes
        ]
        for step in public_steps:
            for photo in step.get("photos") or []:
                photo["preview_url"] = (
                    "/api/polling-work-orders/photos/"
                    f"{quote(str(photo.get('photo_id') or ''), safe='')}"
                    f"?token={quote(str(token or ''), safe='')}"
                )
        work_orders = []
        for run_index, run in enumerate(group.get("runs") or [], start=1):
            run_steps = [
                step
                for step in steps
                if int(step.get("run_index") or 0) == run_index
            ]
            completed_steps = sum(1 for step in run_steps if self._step_done(step))
            state = (
                "completed"
                if run_steps and completed_steps == len(run_steps)
                else "active"
                if run_index == selected_run_index
                else "available"
                if str(group.get("state") or "") == "active" and not selected_run_index
                else "locked"
            )
            work_orders.append(
                {
                    "run_index": run_index,
                    "from_unit": str(run.get("from_unit") or ""),
                    "to_unit": str(run.get("to_unit") or ""),
                    "label": _run_label(_stored_work_order_type(group), run),
                    "step_count": len(run_steps),
                    "completed_steps": completed_steps,
                    "state": state,
                    "selectable": state in {"active", "available"},
                }
            )
        selected_steps = [
            step
            for step in steps
            if int(step.get("run_index") or 0) == selected_run_index
        ]
        selection_owner = str(group.get("selected_by_role") or "")
        can_release_selection = bool(
            selected_run_index
            and (not selection_owner or selection_owner == role)
            and not any(
                step.get("operator_confirmation")
                or step.get("reviewer_confirmation")
                or step.get("photos")
                for step in selected_steps
            )
        )
        can_rollback_previous = bool(
            role == "reviewer"
            and str(group.get("state") or "") == "active"
            and selected_run_index
            and current_index > 0
            and current_index < len(steps)
            and int(steps[current_index - 1].get("run_index") or 0)
            == selected_run_index
            and self._step_done(steps[current_index - 1])
        )
        return {
            "group_id": str(group.get("group_id") or ""),
            "title": str(group.get("title") or ""),
            "work_type": _stored_work_order_type(group),
            "sop_name": str(group.get("sop_name") or ""),
            "role": role,
            "role_label": "操作人" if role == "operator" else "现场审核人",
            "assigned_person": ({'name': self.operator_names(group)} if role == 'operator' and len(self.operators(group)) > 1 else copy.deepcopy(group.get(role) or {})),
            "operators": copy.deepcopy(self.operators(group)),
            "state": str(group.get("state") or ""),
            "version": int(group.get("version") or 0),
            "current_index": current_index,
            "total_steps": len(steps),
            "current_run_index": selected_run_index,
            "can_release_selection": can_release_selection,
            "can_rollback_previous": can_rollback_previous,
            "work_orders": work_orders,
            "steps": public_steps,
            "last_error": str(group.get("last_error") or ""),
        }

    def activate(
        self,
        token: str,
        *,
        run_index: int,
        expected_version: int,
    ) -> dict:
        with self._lock:
            group, _role = self._resolve_token(token)
            if str(group.get("state") or "") != "active":
                raise PortalConflictError("当前工单已不能开始倒计时。")
            steps = list(group.get("steps") or [])
            selected_run_index = self._selected_run_index(group, steps)
            if selected_run_index and selected_run_index != int(run_index or 0):
                raise PortalConflictError("另一角色已选择其他工单，请进入已选择的工单。")
            run_indexes = [
                index
                for index, item in enumerate(steps)
                if int(item.get("run_index") or 0) == int(run_index or 0)
                and not self._step_done(item)
            ]
            if not run_indexes:
                raise PortalConflictError("所选工单已完成。")
            current_index = int(group.get("current_index") or 0)
            if current_index not in run_indexes:
                current_index = run_indexes[0]
            step = steps[current_index]
            if float(step.get("activated_at_ts") or 0) > 0:
                return self.session(token)
            if int(expected_version or 0) != int(group.get("version") or 0):
                raise PortalConflictError("工单状态已更新，请刷新后重试。")
            step["activated_at_ts"] = time.time()
            selected_by_role = (
                str(group.get("selected_by_role") or "")
                if selected_run_index
                else _role
            )
            group.update(
                {
                    "steps": steps,
                    "current_index": current_index,
                    "selected_run_index": int(run_index or 0),
                    "selected_by_role": selected_by_role,
                    "version": int(group.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "last_error": "",
                }
            )
            self.state_store.put_document(
                POLLING_WORK_ORDER_NAMESPACE,
                str(group.get("target_record_id") or ""),
                group,
            )
        return self.session(token)

    def release_selection(
        self,
        token: str,
        *,
        run_index: int,
        expected_version: int,
    ) -> dict:
        with self._lock:
            group, role = self._resolve_token(token)
            if str(group.get("state") or "") != "active":
                raise PortalConflictError("当前工单已不能退出选择。")
            steps = list(group.get("steps") or [])
            selected_run_index = self._selected_run_index(group, steps)
            if not selected_run_index:
                return self.session(token)
            if selected_run_index != int(run_index or 0):
                raise PortalConflictError("当前选择已变化，请刷新后重试。")
            selection_owner = str(group.get("selected_by_role") or "")
            if selection_owner and selection_owner != role:
                raise PortalConflictError("当前工单由另一角色选择，不能代为退出。")
            if int(expected_version or 0) != int(group.get("version") or 0):
                raise PortalConflictError("工单状态已更新，请刷新后重试。")
            selected_steps = [
                step
                for step in steps
                if int(step.get("run_index") or 0) == selected_run_index
            ]
            if any(
                step.get("operator_confirmation")
                or step.get("reviewer_confirmation")
                or step.get("photos")
                for step in selected_steps
            ):
                raise PortalConflictError("当前工单已有操作记录，不能退出后改选其他工单。")
            for step in selected_steps:
                step["activated_at_ts"] = 0.0
            remaining_indexes = [
                index
                for index, step in enumerate(steps)
                if not self._step_done(step)
            ]
            group.update(
                {
                    "steps": steps,
                    "current_index": remaining_indexes[0] if remaining_indexes else len(steps),
                    "selected_run_index": 0,
                    "selected_by_role": "",
                    "version": int(group.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "last_error": "",
                }
            )
            self.state_store.put_document(
                POLLING_WORK_ORDER_NAMESPACE,
                str(group.get("target_record_id") or ""),
                group,
            )
        return self.session(token)

    def confirm(
        self,
        token: str,
        *,
        step_key: str,
        expected_version: int,
        actual_open_id: str = "",
        actual_name: str = "",
    ) -> dict:
        with self._lock:
            group, role = self._resolve_token(token)
            if int(expected_version or 0) != int(group.get("version") or 0):
                steps = list(group.get("steps") or [])
                prior = next((item for item in steps if str(item.get("step_key") or "") == str(step_key or "")), None)
                if prior and prior.get(f"{role}_confirmation"):
                    return self.session(token)
                raise PortalConflictError("工单状态已更新，请刷新后重试。")
            steps = list(group.get("steps") or [])
            current_index = int(group.get("current_index") or 0)
            selected_run_index = self._selected_run_index(group, steps)
            if not selected_run_index:
                raise PortalConflictError("请先从工单总览选择要执行的工单。")
            if current_index >= len(steps):
                return self.session(token)
            step = steps[current_index]
            if int(step.get("run_index") or 0) != selected_run_index:
                raise PortalConflictError("当前工单选择已变化，请刷新后重试。")
            if str(step.get("step_key") or "") != str(step_key or ""):
                raise PortalConflictError("只能确认当前步骤。")
            time_limit = int(step.get("time_limit_seconds") or 0)
            activated_at = float(step.get("activated_at_ts") or 0)
            if time_limit > 0 and activated_at <= 0:
                raise PortalConflictError("请先进入当前工单并启动步骤倒计时。")
            available_at = activated_at + time_limit
            if time.time() < available_at:
                raise PortalConflictError(
                    f"当前步骤还需等待 {max(1, int(math.ceil(available_at - time.time())))} 秒。"
                )
            if not bool(step.get(f"{role}_required")):
                raise PortalConflictError("当前步骤不需要该角色确认。")
            if role == "reviewer" and step.get("operator_required") and not step.get("operator_confirmation"):
                raise PortalConflictError("请先等待操作人确认。")
            if self._step_photo_required(step) and not self._step_has_local_photo(group, step):
                raise PortalConflictError("请先拍摄并上传当前步骤照片。")
            if not step.get(f"{role}_confirmation"):
                assigned = group.get(role) or {}
                if role == 'operator' and len(self.operators(group)) > 1:
                    assigned = next((p for p in self.operators(group) if actual_open_id and p.get('open_id') == actual_open_id),
                                    {'name': self.operator_names(group) + '（操作组）'})
                step[f"{role}_confirmation"] = {
                    "assigned_record_id": str(assigned.get("record_id") or ""),
                    "assigned_name": str(assigned.get("name") or ""),
                    "actual_open_id": str(actual_open_id or ""),
                    "actual_name": str(actual_name or ""),
                    "confirmed_at": self._now_text(),
                }
            required_done = (
                (not step.get("operator_required") or bool(step.get("operator_confirmation")))
                and (not step.get("reviewer_required") or bool(step.get("reviewer_confirmation")))
            )
            if required_done:
                reminder_minutes = int(step.get("delay_reminder_minutes") or 0)
                if reminder_minutes and not step.get("delay_reminder"):
                    completed_at = time.time()
                    step["delay_reminder"] = {
                        "reminder_id": uuid.uuid4().hex,
                        "completed_at_ts": completed_at,
                        "due_at_ts": completed_at + reminder_minutes * 60,
                        "state": "pending",
                        "sent_open_ids": [],
                        "attempts": 0,
                    }
                next_indexes = [
                    index
                    for index, item in enumerate(steps)
                    if int(item.get("run_index") or 0) == selected_run_index
                    and not self._step_done(item)
                ]
                remaining_indexes: list[int] = []
                if next_indexes:
                    group["current_index"] = next_indexes[0]
                    steps[next_indexes[0]]["activated_at_ts"] = time.time()
                else:
                    group["selected_run_index"] = 0
                    group["selected_by_role"] = ""
                    remaining_indexes = [
                        index
                        for index, item in enumerate(steps)
                        if not self._step_done(item)
                    ]
                    group["current_index"] = remaining_indexes[0] if remaining_indexes else len(steps)
                if not next_indexes and not remaining_indexes:
                    group["state"] = "upload_pending"
            group.update(
                {
                    "steps": steps,
                    "version": int(group.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "last_error": "",
                }
            )
            self.state_store.put_document(
                POLLING_WORK_ORDER_NAMESPACE,
                str(group.get("target_record_id") or ""),
                group,
            )
        return self.session(token)

    def rollback_previous(
        self,
        token: str,
        *,
        step_key: str,
        expected_version: int,
        actual_open_id: str = "",
        actual_name: str = "",
    ) -> dict:
        with self._lock:
            group, role = self._resolve_token(token)
            if role != "reviewer":
                raise PortalConflictError("只有现场审核人可以回退上一步。")
            if str(group.get("state") or "") != "active":
                raise PortalConflictError("当前工单已不能回退步骤。")
            if int(expected_version or 0) != int(group.get("version") or 0):
                raise PortalConflictError("工单状态已更新，请刷新后重试。")
            steps = list(group.get("steps") or [])
            current_index = int(group.get("current_index") or 0)
            selected_run_index = self._selected_run_index(group, steps)
            if not selected_run_index or not 0 < current_index < len(steps):
                raise PortalConflictError("当前没有可回退的上一步。")
            current = steps[current_index]
            previous = steps[current_index - 1]
            if str(current.get("step_key") or "") != str(step_key or ""):
                raise PortalConflictError("当前步骤已变化，请刷新后重试。")
            if int(previous.get("run_index") or 0) != selected_run_index:
                raise PortalConflictError("当前工单没有可回退的上一步。")
            if not self._step_done(previous):
                raise PortalConflictError("上一步尚未完成，无需回退。")
            photo_root = (
                self._group_storage_directory(group)
                / "photos"
            ).resolve()
            discarded_paths: list[Path] = []
            for index in (current_index - 1, current_index):
                item = steps[index]
                discarded_paths.extend(
                    Path(str(photo.get("path") or "")).resolve()
                    for photo in item.get("photos") or []
                    if isinstance(photo, dict)
                )
                item["photos"] = []
                item["operator_confirmation"] = {}
                item["reviewer_confirmation"] = {}
                item.pop("delay_reminder", None)
                item["activated_at_ts"] = time.time() if index == current_index - 1 else 0.0
            group.update(
                {
                    "steps": steps,
                    "current_index": current_index - 1,
                    "version": int(group.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "last_error": "",
                    "last_rollback": {
                        "from_step_key": str(current.get("step_key") or ""),
                        "to_step_key": str(previous.get("step_key") or ""),
                        "actual_open_id": str(actual_open_id or ""),
                        "actual_name": str(actual_name or ""),
                        "rolled_back_at": self._now_text(),
                    },
                }
            )
            self.state_store.put_document(
                POLLING_WORK_ORDER_NAMESPACE,
                str(group.get("target_record_id") or ""),
                group,
            )
            for path in discarded_paths:
                if path.is_file() and path.is_relative_to(photo_root):
                    try:
                        path.unlink()
                    except OSError:
                        pass
        return self.session(token)

    def add_step_photo(
        self,
        token: str,
        *,
        step_key: str,
        expected_version: int,
        file_name: str,
        mime_type: str,
        content: bytes,
    ) -> dict:
        content = bytes(content or b"")
        if not content:
            raise PortalError("操作照片或附件内容为空。")
        if len(content) > POLLING_STEP_ATTACHMENT_MAX_BYTES:
            raise PortalError("单个工单附件不能超过 20MB。")
        source_digest = hashlib.sha256(content).hexdigest()
        if len(content) <= POLLING_STEP_PHOTO_MAX_BYTES:
            try:
                content, file_name, mime_type = _prepare_step_photo(content, file_name, mime_type)
            except PortalError:
                mime_type = STEP_ATTACHMENT_MIME
        else:
            mime_type = STEP_ATTACHMENT_MIME
        with self._lock:
            group, role = self._resolve_token(token)
            if str(group.get("state") or "") != "active":
                raise PortalConflictError("当前工单已不能上传步骤照片。")
            if int(expected_version or 0) != int(group.get("version") or 0):
                raise PortalConflictError("工单状态已更新，请刷新后重试。")
            steps = list(group.get("steps") or [])
            selected_run_index = self._selected_run_index(group, steps)
            if not selected_run_index:
                raise PortalConflictError("请先从工单总览选择要执行的工单。")
            current_index = int(group.get("current_index") or 0)
            if current_index >= len(steps):
                raise PortalConflictError("当前工单步骤已完成。")
            step = steps[current_index]
            if int(step.get("run_index") or 0) != selected_run_index:
                raise PortalConflictError("当前工单选择已变化，请刷新后重试。")
            if str(step.get("step_key") or "") != str(step_key or ""):
                raise PortalConflictError("只能给当前步骤拍照。")
            if step.get("reviewer_confirmation") or (
                role == "operator" and step.get("operator_confirmation")
            ):
                raise PortalConflictError("当前步骤已有确认，不能再添加操作照片。")
            digest = hashlib.sha256(content).hexdigest()
            existing_photos = list(step.get("photos") or [])
            if any(
                str(photo.get("sha256") or "") == digest or photo.get("source_sha256") == source_digest
                for photo in existing_photos
                if isinstance(photo, dict)
            ):
                return self.session(token)
            if len(existing_photos) >= POLLING_STEP_MAX_PHOTOS:
                raise PortalError(
                    f"每个步骤最多上传 {POLLING_STEP_MAX_PHOTOS} 个操作照片或附件。"
                )
            total_photos = sum(
                len(item.get("photos") or [])
                for item in steps
                if isinstance(item, dict)
            )
            if total_photos >= POLLING_WORK_ORDER_MAX_PHOTOS:
                raise PortalError(
                    f"整个工单组最多上传 {POLLING_WORK_ORDER_MAX_PHOTOS} 个操作照片或附件。"
                )
            total_photo_bytes = sum(
                int(photo.get("size") or 0)
                for item in steps
                if isinstance(item, dict)
                for photo in item.get("photos") or []
                if isinstance(photo, dict)
            )
            if total_photo_bytes + len(content) > POLLING_WORK_ORDER_MAX_PHOTO_BYTES:
                raise PortalError("整个工单组的照片和附件总大小不能超过 200MB。")
            group_directory = self._group_storage_directory(group)
            directory = (group_directory / "photos").resolve()
            if not directory.is_relative_to(group_directory):
                raise PortalError("操作照片路径无效。")
            directory.mkdir(parents=True, exist_ok=True)
            photo_id = uuid.uuid4().hex
            default_name = "step_attachment.bin" if mime_type == STEP_ATTACHMENT_MIME else "step_photo.png"
            safe_name = _safe_file_name(file_name or default_name)
            path = (directory / f"{photo_id}_{safe_name}").resolve()
            if not path.is_relative_to(directory):
                raise PortalError("操作照片路径无效。")
            temporary = path.with_suffix(path.suffix + ".tmp")
            temporary.write_bytes(content)
            os.replace(temporary, path)
            step["photos"] = existing_photos + [
                {
                    "photo_id": photo_id,
                    "name": safe_name,
                    "mime_type": str(mime_type or "image/png"),
                    "size": len(content),
                    "sha256": digest,
                    **({"source_sha256": source_digest} if source_digest != digest else {}),
                    "path": str(path),
                    "uploaded_role": role,
                    "uploaded_at": self._now_text(),
                }
            ]
            group.update(
                {
                    "steps": steps,
                    "version": int(group.get("version") or 0) + 1,
                    "updated_at": self._now_text(),
                    "last_error": "",
                }
            )
            try:
                self.state_store.put_document(
                    POLLING_WORK_ORDER_NAMESPACE,
                    str(group.get("target_record_id") or ""),
                    group,
                )
            except Exception:
                try:
                    path.unlink()
                except OSError:
                    pass
                raise
        return self.session(token)

    def step_photo_content(
        self, token: str, *, photo_id: str
    ) -> tuple[bytes, str, str]:
        group, _role = self._resolve_token(token)
        photo = next(
            (
                item
                for step in group.get("steps") or []
                for item in step.get("photos") or []
                if str(item.get("photo_id") or "") == str(photo_id or "")
            ),
            None,
        )
        if not photo:
            raise PortalNotFoundError("操作照片不存在。")
        directory = (self._group_storage_directory(group) / "photos").resolve()
        path = Path(str(photo.get("path") or "")).resolve()
        if not path.is_file() or not path.is_relative_to(directory):
            raise PortalNotFoundError("操作照片文件不存在。")
        return (
            path.read_bytes(),
            str(photo.get("mime_type") or "image/png"),
            str(photo.get("name") or path.name),
        )

    def build_execution_workbook(self, target_record_id: str) -> dict:
        group = self.get_group(target_record_id)
        work_type = _stored_work_order_type(group)
        if str(group.get("state") or "") not in {"upload_pending", "completed"}:
            raise PortalConflictError("工单步骤尚未全部完成。")
        try:
            from openpyxl import load_workbook
            from openpyxl.drawing.image import Image as ExcelImage
            from openpyxl.utils import get_column_letter
            from PIL import Image as PillowImage
            from PIL import ImageOps
        except Exception as exc:
            raise PortalError("缺少 openpyxl/Pillow，无法生成工单表格。") from exc
        template_path = Path(self.work_order_template_path).resolve()
        if not template_path.is_file():
            raise PortalError("工单模板不存在。")
        try:
            with zipfile.ZipFile(template_path) as archive:
                logo_bytes = archive.read("xl/media/image1.png")
        except Exception as exc:
            raise PortalError("工单模板中的Logo无法读取。") from exc
        directory = self._group_storage_directory(group)
        directory.mkdir(parents=True, exist_ok=True)
        photo_root = (directory / "photos").resolve()
        steps = [item for item in group.get("steps") or [] if isinstance(item, dict)]
        attachments = {}
        for step in steps:
            for photo in step.get("photos") or []:
                if not isinstance(photo, dict) or photo.get("mime_type") != STEP_ATTACHMENT_MIME:
                    continue
                attachment_path = Path(str(photo.get("path") or "")).resolve()
                if not attachment_path.is_relative_to(photo_root) or not attachment_path.is_file():
                    raise PortalError(f"工单操作附件不存在：{photo.get('name') or '-'}。")
                if not 0 < attachment_path.stat().st_size <= POLLING_STEP_ATTACHMENT_MAX_BYTES:
                    raise PortalError(f"工单操作附件大小无效：{photo.get('name') or '-'}。")
                digest = str(photo.get("sha256") or "")
                if digest != _file_sha256(attachment_path):
                    raise PortalError(f"工单操作附件内容已变化：{photo.get('name') or '-'}。")
                attachments.setdefault(digest, {
                    "name": _safe_file_name(photo.get("name")), "path": str(attachment_path), "sha256": digest
                })
        path = (directory / POLLING_WORK_ORDER_CACHE_NAME).resolve()
        if path.is_file():
            size = path.stat().st_size
            if size > POLLING_WORK_ORDER_MAX_BYTES:
                raise PortalError("工单Excel超过允许大小，已停止上传。")
            return {
                "name": self._workbook_output_name(group),
                "path": str(path),
                "size": size,
                "sha256": _file_sha256(path),
                "attachments": list(attachments.values()),
            }
        runs = [item for item in group.get("runs") or [] if isinstance(item, dict)]
        if not runs:
            raise PortalError("工单缺少执行项。")
        try:
            workbook = load_workbook(
                template_path,
                data_only=False,
                read_only=False,
                keep_links=False,
            )
        except Exception as exc:
            raise PortalError("工单模板无法打开。") from exc
        template_sheet = workbook.active
        sheets = [template_sheet]
        for _ in runs[1:]:
            sheets.append(workbook.copy_worksheet(template_sheet))
        image_handles: list[Any] = []
        try:
            for run_index, (run, sheet) in enumerate(zip(runs, sheets), start=1):
                run_steps = [
                    step
                    for step in steps
                    if int(step.get("run_index") or 0) == run_index
                ]
                if not run_steps:
                    raise PortalError(f"工单{run_index}缺少操作步骤。")
                run_label = _run_label(work_type, run)
                sheet.title = f"工单{run_index} {run_label}"[:31]
                sheet["A1"] = None
                sheet["C3"] = _excel_text("、".join(run.get("execution_operator_names") or []) or self.operator_names(group))
                sheet["D3"] = _excel_text("、".join(run.get("execution_reviewer_names") or []) or (group.get("reviewer") or {}).get("name"))
                confirmed_times = [
                    str((step.get(key) or {}).get("confirmed_at") or "").strip()
                    for step in run_steps
                    for key in ("operator_confirmation", "reviewer_confirmation")
                    if str((step.get(key) or {}).get("confirmed_at") or "").strip()
                ]
                completion_text = max(confirmed_times) if confirmed_times else str(
                    group.get("updated_at") or self._now_text()
                )
                try:
                    sheet["E3"] = dt.datetime.strptime(
                        completion_text, "%Y-%m-%d %H:%M:%S"
                    )
                    sheet["E3"].number_format = "yyyy-mm-dd hh:mm:ss"
                except ValueError:
                    sheet["E3"] = _excel_text(completion_text)
                sheet["B7"] = _excel_text(
                    f"{group.get('sop_name') or (({'maintenance': '维保', 'adjust': '设备调整'}.get(work_type, '轮巡')) + '操作流程')} · {run_label}"
                )

                source_styles = [
                    copy.copy(sheet.cell(row=10, column=column)._style)
                    for column in range(1, 6)
                ]
                source_height = float(sheet.row_dimensions[10].height or 156.5)
                for merged in list(sheet.merged_cells.ranges):
                    if int(merged.min_row) >= 9:
                        sheet.unmerge_cells(str(merged))
                if len(run_steps) > 2:
                    sheet.insert_rows(11, amount=len(run_steps) - 2)
                elif len(run_steps) == 1:
                    sheet.delete_rows(10, amount=1)

                logo_buffer = io.BytesIO(logo_bytes)
                logo = ExcelImage(logo_buffer)
                logo.width = 163
                logo.height = 59
                sheet.add_image(logo, "A1")
                image_handles.extend((logo_buffer, logo))
                max_photo_count = max(
                    len(step.get("photos") or []) for step in run_steps
                )
                last_column = 5 + max(0, max_photo_count - 1)
                for column in range(6, last_column + 1):
                    sheet.column_dimensions[get_column_letter(column)].width = 34

                for step_offset, step in enumerate(run_steps):
                    row_number = 9 + step_offset
                    sheet.row_dimensions[row_number].height = source_height
                    for column, style in enumerate(source_styles, start=1):
                        sheet.cell(row=row_number, column=column)._style = copy.copy(
                            style
                        )
                    for column in range(6, last_column + 1):
                        sheet.cell(row=row_number, column=column)._style = copy.copy(
                            source_styles[2]
                        )
                    sheet.merge_cells(
                        start_row=row_number,
                        start_column=1,
                        end_row=row_number,
                        end_column=2,
                    )
                    sheet.merge_cells(
                        start_row=row_number,
                        start_column=4,
                        end_row=row_number,
                        end_column=5,
                    )
                    sheet.cell(row=row_number, column=1).value = None
                    sheet.cell(row=row_number, column=3).value = int(
                        step.get("step_index") or step_offset + 1
                    )
                    sheet.cell(row=row_number, column=4).value = _excel_text(
                        step.get("content")
                    )
                    photos = [
                        item
                        for item in step.get("photos") or []
                        if isinstance(item, dict)
                    ]
                    if not photos and self._step_photo_required(step):
                        raise PortalError(
                            f"工单{run_index}第{step_offset + 1}步缺少操作照片。"
                        )
                    for photo_index, photo in enumerate(photos):
                        anchor_column = "A" if photo_index == 0 else get_column_letter(5 + photo_index)
                        if photo.get("mime_type") == STEP_ATTACHMENT_MIME:
                            cell = sheet[f"{anchor_column}{row_number}"]
                            cell.value = f"附件：{_safe_file_name(photo.get('name'))}"
                            alignment = copy.copy(cell.alignment)
                            alignment.wrap_text = True
                            cell.alignment = alignment
                            continue
                        photo_path = Path(str(photo.get("path") or "")).resolve()
                        if (
                            not photo_path.is_file()
                            or not photo_path.is_relative_to(photo_root)
                        ):
                            raise PortalError(
                                f"工单{run_index}第{step_offset + 1}步的本地照片不存在。"
                            )
                        try:
                            with PillowImage.open(photo_path) as source:
                                normalized = ImageOps.exif_transpose(source)
                                if "A" in normalized.getbands():
                                    prepared = PillowImage.new(
                                        "RGB", normalized.size, "white"
                                    )
                                    prepared.paste(
                                        normalized,
                                        mask=normalized.getchannel("A"),
                                    )
                                else:
                                    prepared = normalized.convert("RGB")
                                width, height = prepared.size
                                scale = min(
                                    1.0,
                                    230 / max(1, width),
                                    190 / max(1, height),
                                )
                                target_width = max(1, int(round(width * scale)))
                                target_height = max(1, int(round(height * scale)))
                                if (target_width, target_height) != prepared.size:
                                    prepared = prepared.resize(
                                        (target_width, target_height),
                                        getattr(
                                            PillowImage, "Resampling", PillowImage
                                        ).LANCZOS,
                                    )
                                photo_buffer = io.BytesIO()
                                prepared.save(photo_buffer, format="PNG", optimize=True)
                        except Exception as exc:
                            raise PortalError(
                                f"工单{run_index}第{step_offset + 1}步的照片无法写入Excel。"
                            ) from exc
                        photo_buffer.seek(0)
                        excel_photo = ExcelImage(photo_buffer)
                        excel_photo.width = target_width
                        excel_photo.height = target_height
                        sheet.add_image(excel_photo, f"{anchor_column}{row_number}")
                        image_handles.extend((photo_buffer, excel_photo))

                last_row = 8 + len(run_steps)
                sheet.print_area = f"A1:{get_column_letter(last_column)}{last_row}"
                sheet.print_title_rows = "8:8"
                sheet.page_setup.orientation = "portrait"
                sheet.page_setup.paperSize = sheet.PAPERSIZE_A4
                sheet.page_setup.scale = None
                sheet.page_setup.fitToWidth = 1
                sheet.page_setup.fitToHeight = 0
                sheet.sheet_properties.pageSetUpPr.fitToPage = True
                sheet.print_options.horizontalCentered = True
            temporary = path.with_suffix(path.suffix + ".tmp")
            if temporary.is_file():
                temporary.unlink()
            workbook.save(temporary)
            os.replace(temporary, path)
            if path.stat().st_size > POLLING_WORK_ORDER_MAX_BYTES:
                raise PortalError("工单Excel超过允许大小，已停止上传。")
        except Exception:
            temporary = path.with_suffix(path.suffix + ".tmp")
            if temporary.is_file():
                temporary.unlink()
            raise
        finally:
            workbook.close()
        return {
            "name": self._workbook_output_name(group),
            "path": str(path),
            "size": path.stat().st_size,
            "sha256": _file_sha256(path),
            "attachments": list(attachments.values()),
        }

    def pending_upload_groups(self) -> list[dict]:
        return [
            copy.deepcopy(document.get("payload") or {})
            for document in self.state_store.list_documents(POLLING_WORK_ORDER_NAMESPACE)
            if isinstance(document.get("payload"), dict)
            and str((document.get("payload") or {}).get("state") or "") == "upload_pending"
        ]

    def pending_bindings(self) -> list[dict]:
        return [row["payload"] for row in self.state_store.list_documents(POLLING_WORK_ORDER_NAMESPACE)
                if isinstance(row.get("payload"), dict) and row["payload"].get("state") == "binding_pending"]

    def remove_binding(self, target_record_id: str, *, binding_id: str, expected_binding: str,
                       expected_version: int, binding_request: str, discard_progress: bool) -> dict:
        with self._lock:
            current = self.get_group(target_record_id)
            if _stored_work_order_type(current) != "polling" or current.get("state") not in {"active", "upload_pending", "completed"}:
                raise PortalConflictError("当前轮巡工单不能解除关联。")
            if str(current.get("binding_id") or "") != expected_binding or current.get("version") != expected_version:
                raise PortalConflictError("工单状态已变化，请刷新后重新办理。")
            if self.state_store.get_document(POLLING_WORK_ORDER_SUPERSEDED, binding_id):
                raise PortalConflictError("该解除关联请求已处理，请刷新核对。")
            if not discard_progress and any(run["started"] for run in self.management_status(current)["runs"]):
                raise PortalConflictError("已有办理记录，请确认归档原工单进度后解除关联。")
            group = copy.deepcopy(current)
            generated = set(current.get("uploaded_file_tokens") or [])
            for key in ("uploaded_by_sha256", "uploaded_step_attachment_by_sha256"):
                generated.update((current.get(key) or {}).values())
            group.update(binding_id=binding_id, binding_request=binding_request, state="binding_pending",
                         binding_next_state="cancelled", cancel_reason="manual_unbound", token_hashes={},
                         binding_cleanup_tokens=sorted(generated), version=current["version"] + 1, last_error="")
            self.state_store.put_documents_atomic({(POLLING_WORK_ORDER_NAMESPACE, target_record_id): group,
                                                   (POLLING_WORK_ORDER_SUPERSEDED, binding_id): current})
            return group

    def finish_binding(self, target_record_id: str, binding_id: str, error: str = "") -> None:
        with self._lock:
            group = self.get_group(target_record_id)
            if group.get("binding_id") != binding_id or group.get("state") != "binding_pending":
                return
            if not error:
                group["state"] = group.pop("binding_next_state", "active")
                group.pop("binding_cleanup_tokens", None)
                group["version"] += 1
            group.update(last_error=error, updated_at=self._now_text())
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)

    def restore_deleted_group(self, original_id: str, target_id: str, *, work_type: str, undo_id: str) -> None:
        if not original_id or not target_id or not undo_id:
            return
        with self._lock:
            try:
                group = self.get_group(original_id)
            except PortalNotFoundError:
                return
            if (group.get("work_type", "polling") != work_type or group.get("state") != "cancelled"
                    or group.get("cancel_reason") not in {"target_deleted", "target_not_found"}):
                return
            existing = self.state_store.get_document(POLLING_WORK_ORDER_NAMESPACE, target_id) if original_id != target_id else None
            if existing:
                if existing.get("binding_id") == undo_id:
                    return
                raise PortalConflictError("恢复后的通告已关联其他工单，请核对后继续回退。")
            phase = group.get("state_before_cancel")
            relay = group.get("relay") or {}
            group.update(
                group_id=target_id, target_record_id=target_id, binding_id=undo_id, notifications={},
                storage_key=group.get("storage_key") or original_id,
                state=phase if phase in {"active", "upload_pending", "completed", "binding_pending"} else "active",
                version=int(group.get("version") or 0) + 1, updated_at=self._now_text(), last_error="",
                relay={key: relay[key] for key in ("mode", "relay_url", "fallback_reason") if key in relay},
                token_hashes={role: hashlib.sha256(self.role_token(target_id, role, binding_id=undo_id).encode()).hexdigest()
                              for role in ("operator", "reviewer")},
            )
            group.pop("cancel_reason", None)
            group.pop("state_before_cancel", None)
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_id, group)

    def open_groups(self) -> list[dict]:
        return [
            copy.deepcopy(document.get("payload") or {})
            for document in self.state_store.list_documents(POLLING_WORK_ORDER_NAMESPACE)
            if isinstance(document.get("payload"), dict)
            and str((document.get("payload") or {}).get("state") or "")
            in {"active", "upload_pending", "completed"}
        ]

    def update_relay(self, target_record_id: str, changes: dict) -> dict:
        with self._lock:
            group = self.get_group(target_record_id)
            group["relay"] = {**dict(group.get("relay") or {}), **copy.deepcopy(changes or {})}
            group["updated_at"] = self._now_text()
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
        return group

    def mark_public_artifact_ready(self, target_record_id: str) -> dict:
        with self._lock:
            group = self.get_group(target_record_id)
            if str(group.get("state") or "") not in {"completed", "cancelled", "stopped", "binding_pending"}:
                group["state"] = "upload_pending"
                group["last_error"] = ""
                group["updated_at"] = self._now_text()
                self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
        return group

    def save_public_artifact(
        self,
        target_record_id: str,
        *,
        content: bytes,
        name: str,
        expected_sha256: str = "",
    ) -> dict:
        if not content or len(content) > POLLING_WORK_ORDER_MAX_BYTES:
            raise PortalError("公网工单Excel为空或超过允许大小。")
        digest = hashlib.sha256(content).hexdigest()
        expected = str(expected_sha256 or "").strip().lower()
        if expected and not hmac.compare_digest(digest, expected):
            raise PortalError("公网工单Excel校验失败。")
        safe_name = _safe_file_name(name)
        if not safe_name.lower().endswith(".xlsx"):
            safe_name += ".xlsx"
        directory = self._group_storage_directory(self.get_group(target_record_id))
        directory.mkdir(parents=True, exist_ok=True)
        path = (directory / safe_name).resolve()
        if not path.is_relative_to(directory):
            raise PortalError("公网工单Excel路径无效。")
        temporary = path.with_suffix(path.suffix + ".tmp")
        with temporary.open("wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        return {"name": safe_name, "path": str(path), "size": len(content), "sha256": digest}

    def cancel_and_get(self, target_record_id: str, *, reason: str) -> dict:
        self.cancel_group(target_record_id, reason=reason)
        return self.get_group(target_record_id)

    def mark_upload_result(
        self,
        target_record_id: str,
        *,
        success: bool,
        file_tokens: list[str] | None = None,
        photo_file_tokens: list[str] | None = None,
        error: str = "",
    ) -> dict:
        with self._lock:
            group = self.get_group(target_record_id)
            group.update(
                {
                    "state": "completed" if success else "upload_pending",
                    "uploaded_file_tokens": list(dict.fromkeys(file_tokens or group.get("uploaded_file_tokens") or [])),
                    "uploaded_photo_file_tokens": list(
                        dict.fromkeys(
                            photo_file_tokens
                            or group.get("uploaded_photo_file_tokens")
                            or []
                        )
                    ),
                    "last_error": "" if success else str(error or "工单附件上传失败。"),
                    "upload_completed_at": self._now_text() if success else "",
                    "updated_at": self._now_text(),
                    "version": int(group.get("version") or 0) + 1,
                }
            )
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
        return group

    def mark_upload_progress(
        self,
        target_record_id: str,
        *,
        token_by_sha256: dict[str, str],
        workbook_name: str = "",
        photo_token_by_sha256: dict[str, str] | None = None,
        step_attachment_token_by_sha256: dict[str, str] | None = None,
        error: str = "",
    ) -> dict:
        with self._lock:
            group = self.get_group(target_record_id)
            group["uploaded_by_sha256"] = {
                str(key): str(value)
                for key, value in (token_by_sha256 or {}).items()
                if str(key).strip() and str(value).strip()
            }
            if workbook_name:
                group["uploaded_workbook_name"] = str(workbook_name)
            if photo_token_by_sha256 is not None:
                group["uploaded_photo_by_sha256"] = {
                    str(key): str(value)
                    for key, value in photo_token_by_sha256.items()
                    if str(key).strip() and str(value).strip()
                }
            if step_attachment_token_by_sha256 is not None:
                group["uploaded_step_attachment_by_sha256"] = dict(step_attachment_token_by_sha256)
            group["last_error"] = str(error or "")
            group["updated_at"] = self._now_text()
            self.state_store.put_document(
                POLLING_WORK_ORDER_NAMESPACE, target_record_id, group
            )
        return group

    def update_notifications(self, target_record_id: str, notifications: dict, *, binding_id: str) -> dict:
        with self._lock:
            group = self.get_group(target_record_id)
            if str(group.get("binding_id") or "") != binding_id:
                raise PortalConflictError("工单已重新绑定，请刷新最新工单。")
            group["notifications"] = {**(group.get("notifications") or {}), **copy.deepcopy(notifications)}
            group["updated_at"] = self._now_text()
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
        return group

    def cancel_group(self, target_record_id: str, *, reason: str) -> None:
        with self._lock:
            try:
                group = self.get_group(target_record_id)
            except PortalNotFoundError:
                return
            if str(group.get("state") or "") in {"cancelled", "stopped"}:
                return
            # Ending the notice must not discard an already completed work order's pending file.
            if reason == "target_terminal" and group.get("state") == "upload_pending":
                return
            group.update(
                {
                    "state_before_cancel": group.get("state"),
                    "state": "cancelled",
                    "cancel_reason": str(reason or "target_terminal"),
                    "updated_at": self._now_text(),
                    "version": int(group.get("version") or 0) + 1,
                }
            )
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)

    def restore_ended_group(self, target_record_id: str, *, work_type: str) -> None:
        """Undo only this notice's terminal cancellation; execution data stays intact."""
        work_type = _work_order_type(work_type)
        with self._lock:
            try:
                group = self.get_group(target_record_id)
            except PortalNotFoundError:
                return
            if (str(group.get('target_record_id') or target_record_id) != target_record_id
                    or str(group.get('group_id') or target_record_id) != target_record_id
                    or str(group.get('work_type') or 'polling').strip() != work_type
                    or group.get('state') != 'cancelled' or group.get('cancel_reason') != 'target_terminal'):
                return
            state = group.get('state_before_cancel')
            if state not in {'active', 'upload_pending', 'completed', 'binding_pending'}:
                # Older cancellations did not retain state; attachments alone cannot prove execution.
                steps = group.get('steps') or []
                finished = bool(steps) and group.get('current_index') == len(steps) and all(
                    isinstance(step, dict) and self._step_done(step) for step in steps)
                state = ('completed' if group.get('uploaded_file_tokens') and group.get('upload_completed_at')
                         else 'upload_pending') if finished else 'active'
            group.update(state=state, updated_at=self._now_text(), version=int(group.get('version') or 0) + 1)
            relay = group.get("relay") or {}
            if relay.get("mode") in {"public_service", "public_relay"}:
                binding = "restore-" + uuid.uuid4().hex
                group.update(binding_id=binding, notifications={},
                             relay={key: relay[key] for key in ("mode", "relay_url", "fallback_reason") if key in relay},
                             token_hashes={role: hashlib.sha256(self.role_token(target_record_id, role, binding_id=binding).encode()).hexdigest()
                                           for role in ("operator", "reviewer")})
            group.pop('cancel_reason', None)
            group.pop('state_before_cancel', None)
            self.state_store.put_document(POLLING_WORK_ORDER_NAMESPACE, target_record_id, group)
