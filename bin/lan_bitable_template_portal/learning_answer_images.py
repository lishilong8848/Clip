"""Private attachments for a learner's own answer or a saved answer history."""
import hashlib
import io
import re
from contextlib import closing
from pathlib import Path
from threading import BoundedSemaphore

from .learning import LearningError, MAX_FILE, MAX_TOTAL, digest


KIND = "submission_image"
MAX_IMAGES = 10
MAX_HEIF_PIXELS = 40_000_000
HEIF_SUFFIXES = {".heic", ".heif"}
HEIF_TYPES = {"image/heic", "image/heif", "image/heic-sequence", "image/heif-sequence"}
_HEIF_DECODE_SLOT = BoundedSemaphore(1)


def _convert_heif(name, content):
    from PIL import Image, ImageOps

    try:
        from pillow_heif import get_file_mimetype, open_heif
    except (ImportError, OSError) as exc:
        raise LearningError("HEIC/HEIF 解码组件不可用，暂时无法转换该照片。", 503) from exc

    try:
        with _HEIF_DECODE_SLOT:
            if get_file_mimetype(content) not in HEIF_TYPES:
                raise ValueError("Invalid HEIF container")
            container = open_heif(content)
            if not 0 < container.size[0] * container.size[1] <= MAX_HEIF_PIXELS:
                raise LearningError(f"「{name}」像素过大，每张 HEIC/HEIF 最多 4000 万像素。", 413)
            primary = container[container.primary_index]
            with primary.to_pillow() as image, io.BytesIO() as output:
                # libheif already applies container rotation/mirroring. For EXIF-only
                # files restore the tag normalized by pillow-heif before baking it in.
                orientation = image.info.get("original_orientation")
                transformed = any(item[0] in {"irot", "imir"} for item in primary._c_image.transformations)
                if orientation and not transformed:
                    image.getexif()[274] = orientation
                    ImageOps.exif_transpose(image, in_place=True)
                alpha = primary.has_alpha
                options = {"icc_profile": image.info.get("icc_profile")}
                if not alpha:
                    options.update(quality=95, subsampling=0)
                with image.convert("RGBA" if alpha else "RGB") as converted:
                    converted.info.clear()
                    converted.save(output, "PNG" if alpha else "JPEG", **options)
                rendered = output.getvalue()
    except (EOFError, IndexError, OSError, RuntimeError, SyntaxError, TypeError, ValueError, Image.DecompressionBombError) as exc:
        raise LearningError(f"「{name}」不是有效的 HEIC/HEIF 照片，或文件已损坏。") from exc

    if len(rendered) > MAX_FILE:
        raise LearningError(f"「{name}」保留清晰度转换后超过 20 MiB，请选择较小的照片。", 413)
    suffix = ".png" if alpha else ".jpg"
    label = f"（由 {Path(name).suffix[1:].upper()} 转换）{suffix}"
    return Path(name).stem[:180 - len(label)] + label, rendered


def _prepare_answer_image(service, name, content):
    name = Path(str(name).replace("\\", "/")).name
    source_sha = hashlib.sha256(content).hexdigest()
    if Path(name).suffix.lower() not in HEIF_SUFFIXES:
        name = service._validate_file(name, content, image_only=True)
        return name, content, source_sha, source_sha
    if not content or len(content) > MAX_FILE or len(name) > 180:
        raise LearningError("HEIC/HEIF 文件为空、名称过长或超过 20 MiB。", 413)
    name, converted = _convert_heif(name, content)
    return name, converted, source_sha, hashlib.sha256(converted).hexdigest()


def _sharing_attempt(service, batch_id, owner, conn):
    from .learning_sharing import key

    batch = service._get("sharing_batch", batch_id, conn)
    attempt = service._get("sharing_attempt", key(batch_id, owner), conn)
    if (not batch or batch.get("status") not in {"published", "closed"}
            or not attempt or attempt.get("deleted_at") or attempt.get("batch_id") != batch_id or attempt.get("open_id") != owner
            or owner in (batch.get("excluded_open_ids") or [])):
        raise LearningError("无权访问该分享会答卷。", 403)
    return batch, attempt


def _sharing_question(service, batch_id, owner, qid, conn):
    batch, attempt = _sharing_attempt(service, batch_id, owner, conn)
    if qid not in (attempt.get("question_ids") or []):
        raise LearningError("题目不属于当前答卷。", 404)
    question = next((item for item in batch["questions"] if item["id"] == qid), None)
    return batch, attempt, question


def upload_answer_images(service, files, fields, actor, *, sharing_allowed=False):
    if not files or len(files) > MAX_IMAGES or sum(len(content) for _, content in files) > MAX_TOTAL:
        raise LearningError("每次最多10张答案图片，合计不超过100MiB。", 413)
    paper_id, batch_id = fields.get("paper_id", ""), fields.get("batch_id", "")
    qid, owner = fields.get("question_id", ""), actor.get("id", "")
    if bool(paper_id) == bool(batch_id) or not qid:
        raise LearningError("请选择一份题单或分享会中的题目。")
    if not owner or actor.get("shared_account") or actor.get("impersonation") or batch_id and not sharing_allowed:
        raise LearningError("仅当前有权限的本人可上传作答图片。", 403)
    prepared = [_prepare_answer_image(service, name, content) for name, content in files]
    if sum(len(content) for _, content, _, _ in prepared) > MAX_TOTAL:
        raise LearningError("转换后图片合计不能超过 100 MiB。", 413)
    additions = {}
    with service.transaction() as conn:
        if paper_id:
            paper = service._paper(paper_id, actor, conn, write=True)
            if fields.get("person_id") != paper.get("person_id"):
                raise LearningError("答题人员已变化，请重新打开当前题单。", 409)
            question = next((item for item in paper["questions"] if item["id"] == qid), None)
            version = str(question.get("version") or "") if question else ""
            if not question or question.get("invalid") or not version or fields.get("question_version") != version:
                raise LearningError("题目已变化，请重新打开后上传。", 409)
            issued = paper["created_at"]
        else:
            batch, attempt, question = _sharing_question(service, batch_id, owner, qid, conn)
            if batch["status"] != "published" or attempt.get("submitted_at"):
                raise LearningError("本答卷已提交或批次已关闭。", 409)
            version = digest([attempt.get("ticket"), question])
            issued = ""
        if not question or question.get("type") != "interview":
            raise LearningError("只有主观题可以上传作答图片。")
        binding = {"owner": owner, "paper_id": paper_id, "batch_id": batch_id,
                   "question_id": qid, "question_version": version, "paper_created_at": issued}
        for name, content, source_sha, stored_sha in prepared:
            identity = "f_" + digest([binding, source_sha])[:32]
            local_file = stored_sha + Path(name).suffix.lower()
            item = service._get("attachment", identity, conn)
            if item and (item.get("kind") != KIND or item.get("submission") != binding):
                raise LearningError("答案图片编号冲突，请重新上传。", 409)
            if not item:
                item = {"id": identity, "name": name, "kind": KIND, "size": len(content),
                        "local_file": local_file, "submission": binding}
            if source_sha == stored_sha or item["local_file"] == local_file:
                service._save_file(item["local_file"], content)
            elif not (service.root / "files" / item["local_file"]).is_file():
                raise LearningError("原转换图已缺失，请重新选择照片。", 409)
            if "_revision" not in item:
                # Learner images stay in private local attachment storage.
                service._put("attachment", identity, item, conn, False)
            additions[identity] = service._public_attachment(item)
    return {"attachments": list(additions.values())}


def resolve_answer_images(service, ids, conn, *, owner, question_id, paper_id="", batch_id="", question_version=""):
    if (not isinstance(ids, list) or len(ids) > MAX_IMAGES
            or any(not isinstance(identity, str) or not re.fullmatch(r"f_[0-9a-f]{32}", identity) for identity in ids)
            or len(ids) != len(set(ids))):
        raise LearningError("答案图片应为不重复的附件编号，最多10张。")
    if not ids:
        return []
    issued = ""
    if batch_id:
        _, attempt, question = _sharing_question(service, batch_id, owner, question_id, conn)
        question_version = digest([attempt.get("ticket"), question])
    else:
        paper = service._get("paper", paper_id, conn)
        if not paper or paper.get("deleted_at"):
            raise LearningError("题单已失效，请重新打开。", 409)
        issued = paper["created_at"]
    binding = {"owner": owner, "paper_id": paper_id, "batch_id": batch_id,
               "question_id": question_id, "question_version": str(question_version), "paper_created_at": issued}
    images = []
    for identity in ids:
        item = service._get("attachment", identity, conn)
        if not item or item.get("kind") != KIND or item.get("submission") != binding:
            raise LearningError("答案图片不属于当前账号、题单或题目版本，请重新上传。", 403)
        local_file = item.get("local_file", "")
        if not local_file or Path(local_file).name != local_file or not (service.root / "files" / local_file).is_file():
            raise LearningError("答案图片尚未保存，请重新上传。", 409)
        images.append(service._public_attachment(item))
    if sum(image["size"] for image in images) > MAX_TOTAL:
        raise LearningError("每题答案图片合计不能超过100MiB。", 413)
    return images


def require_image_access(service, item, actor):
    binding = item.get("submission") or {}
    owner = binding.get("owner")
    if not owner or not actor.get("id") or actor.get("impersonation"):
        raise LearningError("无权查看该作答图片。", 403)
    qid = binding.get("question_id")
    with closing(service._connect()) as conn:
        if binding.get("paper_id"):
            paper = service._paper(binding["paper_id"], actor, conn)
            if paper.get("created_at") != binding.get("paper_created_at"):
                raise LearningError("原题单已失效。", 403)
            if actor["id"] == owner and not actor.get("shared_account"):
                service._paper(paper["id"], actor, conn, write=True)
                return
            entries = (service._get("record", paper["id"], conn) or {}).get("entries", {})
            entry = entries.get(qid, {})
            if any(image.get("id") == item["id"] for attempt in [entry.get("attempt"), *entry.get("practice", [])]
                   if attempt for image in attempt.get("answer_images", [])):
                return
        elif binding.get("batch_id"):
            _, attempt, question = _sharing_question(service, binding["batch_id"], owner, qid, conn)
            if binding.get("question_version") != digest([attempt.get("ticket"), question]):
                raise LearningError("原分享会题目或答卷已失效。", 403)
            if actor["id"] == owner and not actor.get("shared_account"):
                return
            if actor.get("is_admin") and attempt.get("submitted_at"):
                answer = (attempt.get("answers") or {}).get(qid)
                if isinstance(answer, dict) and item["id"] in (answer.get("answer_image_ids") or []):
                    return
    raise LearningError("无权查看该作答图片。", 403)
