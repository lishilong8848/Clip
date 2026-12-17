"""Compare the Lighthouse model's visual evidence with the live notice. Store no model text."""
from __future__ import annotations

import base64
import hashlib
import io
import re
import threading
import time
import unicodedata

from upload_event_module.config import ALI_CONFIRMATION_TYPES

RULE_VERSION = 2
_HEADERS = {
    "maintenance": ("维保通告", "维护通告"),
    "change": ("变更通告", "设备变更"),
    "repair": ("检修通告", "设备检修"),
    "adjust": ("设备调整", "设备调整通告"),
    "polling": ("设备轮巡", "设备轮巡通告"),
}
_RESERVE_LOCK = threading.Lock()


def _image(content):
    """Re-encode only pixels. Strip metadata and bound the resident assistant request."""
    from PIL import Image, ImageOps

    if not content or len(content) > 8 * 1024 * 1024:
        raise ValueError("截图大小异常")
    with Image.open(io.BytesIO(content)) as original:
        if original.width * original.height > 16_000_000 or getattr(original, "is_animated", False):
            raise ValueError("图片尺寸或格式异常")
        image = ImageOps.exif_transpose(original).convert("RGB")
        image.thumbnail((1800, 1800))
        output = io.BytesIO()
        image.save(output, format="JPEG", quality=90)
    data = output.getvalue()
    if not data or len(data) > 2 * 1024 * 1024:
        raise ValueError("截图压缩后大小异常")
    return {"id": hashlib.sha256(data).hexdigest(), "ocr_text": "",
            "data_url": "data:image/jpeg;base64," + base64.b64encode(data).decode("ascii")}


def _clean(value):
    return re.sub(r"\s+", "", unicodedata.normalize("NFKC", str(value or ""))).upper()


def _title(value):
    return re.sub(r"^EA118(?:[_-]C01)?机房", "EA118机房", _clean(value))


def evaluate(task, result):
    if not isinstance(result, dict) or result.get("decision") != "approve":
        reason = {"vision_disabled": "灯塔共享模型未启用或不支持图片输入",
                  "unavailable": "灯塔共享模型暂不可用", "invalid": "模型返回的审核信息不完整或与原文不一致",
                  "unreadable": "无法从截图提取唯一、完整的通告引用和回复"}
        return False, reason.get(result.get("error") if isinstance(result, dict) else None,
                                 "模型未核实唯一、清晰且无条件的操作许可")
    if any(not isinstance(result.get(k), str) for k in ("building", "header", "status", "title", "reply")):
        return False, "模型返回的审核信息不完整"
    work = task.get("work_type") or "change"
    codes = task.get("building_codes") or []
    if work not in _HEADERS or len(codes) != 1 or codes[0] not in ("A", "B", "C", "D", "E", "H", "110"):
        return False, "通告类型或楼栋需人工核实"
    buildings = ("中天变", "110站", "110KV变电站") if codes[0] == "110" else (codes[0] + "楼",)
    if (_clean(result["building"]) not in buildings or result["header"] not in _HEADERS[work]
            or result["status"] not in ("开始", "更新")):
        return False, "截图中的楼栋、类型或通告状态不匹配"
    title = _title(task.get("title"))
    if (not title.startswith(tuple("EA118机房" + b for b in buildings))
            or _title(result["title"]).rstrip(".") != title):
        return False, "引用标题不完整或与当前通告不一致"
    if not re.fullmatch(r"(?:可以操作|同意操作)[!。.]?", _clean(result["reply"])):
        return False, "需人工核实原回复是否明确同意操作"
    return True, "灯塔模型初审通过，楼栋、通告类型、完整标题和许可原文均已核对"


def review(runtime, task):
    fingerprint = task.get("screenshot_fingerprint")
    result = {"fingerprint": fingerprint, "version": RULE_VERSION, "checked_at": time.time(),
              "status": "manual", "reason": "请人工核对历史截图或多张截图"}
    if (not fingerprint or task.get("ai_pending_fingerprint") != fingerprint
            or len(task.get("screenshot_tokens") or []) != 1):
        return result
    try:
        token = task["screenshot_tokens"][0]
        item = next(item for item in task["screenshot_items"]
                    if (item.get("file_token") or item.get("token")) == token)
        content, _ = runtime.service._download_mop_attachment(item)
        image = _image(content)
        evidence = runtime.review_ali_screenshot(image)
        ok, reason = evaluate(task, evidence)
        if ok:
            # Reserve before attempting a write, even when its outcome may be uncertain.
            owner = {"id": task["target_record_id"], "kind": ALI_CONFIRMATION_TYPES[task["work_type"]]}
            with _RESERVE_LOCK:
                previous = runtime.state_store.get_document("ali_approval_image", image["id"])
                if previous and previous != owner:
                    ok, reason = False, "同一截图已用于其他通告，请核对"
                elif not previous:
                    runtime.state_store.put_document("ali_approval_image", image["id"], owner)
        result.update(status="matched" if ok else "manual", reason=reason)
    except Exception:
        result["reason"] = "图片读取失败、模型不可用或审核超时，请核对原图"
    return result
