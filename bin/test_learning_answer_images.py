"""Offline answer-image route, assignment ownership, and persistence checks."""
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lan_bitable_template_portal import learning, learning_routes
from lan_bitable_template_portal.learning_answer_images import resolve_answer_images
from lan_bitable_template_portal.learning_sharing import key


def png(color):
    data = io.BytesIO()
    Image.new("RGB", (4, 4), color).save(data, "PNG")
    return data.getvalue()


def heif_photo(*, alpha=False, metadata_only=False):
    from pillow_heif import from_bytes

    with Image.new("RGBA" if alpha else "RGB", (96, 64), "#14b414") as image:
        image.paste((220, 20, 20, 0) if alpha else (220, 20, 20), (0, 0, 48, 64))
        photo = from_bytes(image.mode, image.size, image.tobytes())
    exif = Image.Exif()
    exif[274] = 6
    photo.info["exif"] = exif.tobytes()
    data = io.BytesIO()
    if metadata_only:
        # Force a genuine encoded file with only EXIF orientation in its metadata.
        with patch("pillow_heif.heif._get_orientation_for_encoder", return_value=1):
            photo.save(data, quality=93)
    else:
        photo.save(data, quality=93)
    return data.getvalue()


class AnswerImageTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="learning-answer-images-")
        self.addCleanup(directory.cleanup)
        self.service = learning.LearningService(root=directory.name)
        self.image = png("red")
        self.actor = "ou_learner"
        self.current = self.actor
        self.impersonation = False
        self.sharing_allowed = True
        self.question = self.service._validated_question({
            "bank": "duty", "stem": "隔离问答题", "type": "interview",
            "answer_text": "隔离参考答案", "status": "published",
        })
        self.another = {**self.question, "id": "question_2"}
        self.choice = self.service._validated_question({
            "bank": "written", "stem": "隔离单选题", "type": "single", "status": "published",
            "options": [{"id": "a", "text": "甲"}, {"id": "b", "text": "乙"}],
            "correct_option_ids": ["a"],
        })
        with self.service.transaction() as conn:
            for pid, open_id in [("personA", self.actor), ("personB", "ou_other")]:
                person = {"id": pid, "name": pid, "active": True, "scopes": ["A"],
                          "aliases": ["staff:" + pid], "login_ids": [open_id]}
                self.service._put("person", pid, person, conn, False)
            for pid, mode, owner in [("daily", "daily", "personA"), ("active", "practice", "personA"), ("foreign", "daily", "personB")]:
                self.service._put("paper", pid, {"id": pid, "person_id": owner, "person": {"id": owner, "name": owner},
                    "scope": "A", "date": learning.now().date().isoformat(), "created_at": learning.stamp(),
                    "shortage": {}, "questions": [self.question, self.another, self.choice], "mode": mode}, conn, False)
            sharing_id = key("batch", self.actor)
            self.service._put("sharing_batch", "batch", {"id": "batch", "status": "published",
                "questions": [self.question, self.another]}, conn, False)
            self.service._put("sharing_attempt", sharing_id, {"id": sharing_id, "batch_id": "batch",
                "open_id": self.actor, "question_ids": [self.question["id"]], "submitted_at": "", "ticket": "original"}, conn, False)
        auth = SimpleNamespace(is_admin=lambda session: session.get("role") == "admin")
        controller = SimpleNamespace(
            _current_session=lambda _: {"user": {"open_id": self.current}, "impersonation": self.impersonation,
                                        "role": "admin" if self.current == "ou_admin" else "building"} if self.current else None,
            _auth_required_response=lambda: JSONResponse({"ok": False}, status_code=401),
            _json_ok=lambda _, _session, data: JSONResponse({"ok": True, "data": data}),
            _request_base_url=lambda request: str(request.base_url),
        )
        app = FastAPI()
        runtime = SimpleNamespace(auth_manager=auth, sharing_exercises=SimpleNamespace(
            allowed=lambda owner: self.sharing_allowed and owner == self.actor))
        with (
            patch.object(learning, "LearningService", return_value=self.service),
            patch("lan_bitable_template_portal.learning_sharing_routes.install"),
        ):
            learning_routes.install_learning_routes(app, controller, runtime)
        self.client = TestClient(app)  # No lifespan or delivery worker.
        self.addCleanup(self.client.close)

    def upload(self, paper="daily", *, q=None, image=None, batch=None, person="personA", version=None, name="answer.png", mime="image/png", **kwargs):
        q = q or self.question
        fields = {"question_id": q["id"]}
        if batch:
            fields["batch_id"] = batch
        else:
            fields.update(paper_id=paper, person_id=person, question_version=version or q["version"])
        return self.client.post("/api/learning/answer-images", data=fields,
            files={"files": (name, image if image is not None else self.image, mime)}, **kwargs)

    def submit(self, ids=None, *, paper="daily", q=None, operation="answer-test", version=0, **changes):
        data = {"question_id": (q or self.question)["id"], "person_id": "personA",
                "operation_id": operation, "answer_text": "", "self_rating": "部分掌握", "version": version, **changes}
        if ids is not None:
            data["answer_image_ids"] = ids
        return self.client.post(f"/api/learning/papers/{paper}/answer", json=data)

    def image_receipt(self, *args, **kwargs):
        response = self.upload(*args, **kwargs)
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()["data"]["attachments"][0]

    def test_heif_native_and_exif_rotation_transparency_and_idempotent_readback(self):
        original = heif_photo()
        attachment = self.image_receipt(image=original, name="相册原图.HEIC", mime="image/heic")
        self.assertEqual(attachment["name"], "相册原图（由 HEIC 转换）.jpg")
        self.assertEqual(attachment, self.image_receipt(image=original, name="same.heif", mime="application/octet-stream"))
        self.assertEqual(len(list((self.service.root / "files").iterdir())), 1)
        response = self.client.get(attachment["url"])
        self.assertEqual(response.headers["content-type"], "image/jpeg")
        self.assertEqual(len(response.content), attachment["size"])
        self.assert_rotated_pixels(response.content, "JPEG")

        exif_only = self.image_receipt(image=heif_photo(metadata_only=True), name="EXIF.heic", mime="image/heic")
        self.assert_rotated_pixels(self.client.get(exif_only["url"]).content, "JPEG")
        alpha = self.image_receipt(batch="batch", image=heif_photo(alpha=True), name="透明图.heif", mime="image/heif")
        self.assertEqual(alpha["name"], "透明图（由 HEIF 转换）.png")
        alpha_response = self.client.get(alpha["url"])
        self.assertEqual(alpha_response.headers["content-type"], "image/png")
        self.assert_rotated_pixels(alpha_response.content, "PNG")
        self.assertEqual(self.submit([alpha["id"]]).status_code, 403)
        submit = self.submit([attachment["id"]])
        self.assertEqual(submit.status_code, 200, submit.text)
        self.assertEqual(submit.json()["data"]["questions"][0]["attempt"]["answer_images"], [attachment])
        if directory := os.environ.get("LEARNING_ANSWER_HEIF_AUDIT_DIR"):
            fixtures = Path(directory) / "fixtures"
            fixtures.mkdir(parents=True, exist_ok=True)
            (fixtures / "photo.heic").write_bytes(original)
            (fixtures / "converted.jpg").write_bytes(response.content)
            (fixtures / "receipt.json").write_text(json.dumps(attachment, ensure_ascii=False), encoding="utf-8")

    def assert_rotated_pixels(self, data, expected_format):
        with Image.open(io.BytesIO(data)) as image:
            self.assertEqual(image.format, expected_format)
            self.assertEqual(image.size, (64, 96))
            self.assertIsNone(image.getexif().get(274))
            if expected_format == "PNG":
                self.assertEqual(image.getpixel((32, 12))[3], 0)
                self.assertEqual(image.getpixel((32, 82))[3], 255)
            else:
                self.assertGreater(image.getpixel((32, 12))[0], 180)
                self.assertGreater(image.getpixel((32, 82))[1], 140)

    def test_damaged_heif_limits_and_legacy_formats(self):
        original = heif_photo()
        before = self.image_receipt()
        cut = original.index(b"mdat") + 5
        damaged = original[:cut]
        response = self.upload(image=damaged, name="损坏.heic", mime="image/heic")
        self.assertEqual(response.status_code, 400, response.text)
        self.assertIn("损坏.heic", response.json()["error"])
        self.assertEqual(self.upload(image=self.image, name="伪装.heif").status_code, 400)
        self.assertEqual(self.client.get(before["url"]).content, self.image)
        self.assertEqual(len(list((self.service.root / "files").iterdir())), 1)
        if directory := os.environ.get("LEARNING_ANSWER_HEIF_AUDIT_DIR"):
            fixtures = Path(directory) / "fixtures"
            fixtures.mkdir(parents=True, exist_ok=True)
            (fixtures / "corrupt.heic").write_bytes(damaged)
            (fixtures / "corrupt.json").write_text(json.dumps(response.json(), ensure_ascii=False), encoding="utf-8")
        with patch("lan_bitable_template_portal.learning_answer_images.MAX_HEIF_PIXELS", 6000):
            oversized = self.upload(image=original, name="相册原图.heic", mime="image/heic")
            self.assertEqual(oversized.status_code, 413, oversized.text)
            self.assertIn("像素过大", oversized.json()["error"])
        with patch("lan_bitable_template_portal.learning_answer_images.MAX_FILE", len(original)):
            oversized = self.upload(image=original, name="相册原图.heic", mime="image/heic")
            self.assertEqual(oversized.status_code, 413, oversized.text)
            self.assertIn("转换后", oversized.json()["error"])
        for name, format_, mime in [("answer.jpg", "JPEG", "image/jpeg"), ("answer.webp", "WEBP", "image/webp")]:
            data = io.BytesIO()
            with Image.new("RGB", (16, 18), "#123457") as image:
                image.save(data, format_)
            old = self.image_receipt(image=data.getvalue(), name=name, mime=mime)
            self.assertEqual(old["name"], name)
            raw = self.client.get(old["url"])
            self.assertEqual(raw.headers["content-type"], mime)
            self.assertEqual(raw.content, data.getvalue())

    def test_image_only_idempotent_and_durable_in_daily_review_and_active_practice(self):
        attachment = self.image_receipt()
        identity = attachment["id"]
        self.assertEqual(self.image_receipt(name="same.png"), attachment)
        self.assertFalse(self.service._get("attachment", identity)["_dirty"])
        self.assertEqual(self.client.get(attachment["url"]).content, self.image)
        self.assertNotIn("answer", self.client.get("/api/learning/papers/daily").json()["data"]["questions"][0])
        submitted = self.submit([identity])
        self.assertEqual(submitted.status_code, 200, submitted.text)
        answer = submitted.json()["data"]["questions"][0]["attempt"]
        self.assertEqual(answer["answer_text"], "")
        self.assertEqual(answer["answer_images"], [attachment])
        self.assertEqual(self.submit([identity]).json()["data"]["version"], 1)
        self.assertEqual(self.submit([], answer_text="different").status_code, 409)
        self.assertEqual(self.submit([identity], paper="active").status_code, 403)
        retry_image = self.image_receipt(image=png("blue"))
        practiced = self.submit([retry_image["id"]], version=1, practice=True, operation="practice-test")
        self.assertEqual(practiced.status_code, 200, practiced.text)
        active = self.image_receipt("active")
        self.assertEqual(self.submit([active["id"]], paper="active").status_code, 200)
        history = self.client.get("/api/learning/attempts").json()["data"]["items"]
        self.assertEqual({(row["paper_id"], row["kind"], row["answer_images"][0]["id"]) for row in history},
            {("daily", "first", identity), ("daily", "practice", retry_image["id"]), ("active", "first", active["id"])})
        restarted = learning.LearningService(root=self.service.root)
        actor = {"id": self.actor, "person_id": "personA"}
        self.assertEqual(restarted.attachment(identity, actor)[0].read_bytes(), self.image)
        paper = restarted.public_paper(restarted._paper("daily", actor), actor)
        self.assertEqual(paper["questions"][0]["practice"][0]["answer_images"], [retry_image])

    def test_binding_and_storage_failure_do_not_save_or_reveal_an_answer(self):
        image = self.image_receipt()
        self.assertEqual(self.submit([image["id"]], q=self.another).status_code, 403)
        self.assertEqual(self.submit([image["id"]], q=self.choice).status_code, 400)
        self.assertEqual(self.submit([image["id"], image["id"]]).status_code, 400)
        self.assertEqual(self.upload(q=self.choice).status_code, 400)
        self.assertEqual(self.upload(version="stale").status_code, 409)
        self.assertEqual(self.upload("foreign", person="personB").status_code, 403)
        self.assertEqual(self.upload(name="unsafe.svg").status_code, 400)
        self.assertEqual(self.upload(name="mismatch.jpg").status_code, 400)
        self.assertEqual(self.upload(headers={"Origin": "https://wrong.test"}).status_code, 403)
        for identity in ["ou_other", "ou_admin", None]:
            self.current = identity
            self.assertEqual(self.client.get(image["url"]).status_code, 403 if identity else 401)
        self.current = self.actor
        self.impersonation = True
        self.assertEqual(self.client.get(image["url"]).status_code, 403)
        self.assertEqual(self.upload().status_code, 403)
        self.assertEqual(self.submit([image["id"]]).status_code, 403)
        self.impersonation = False
        save = self.service._put
        def fail_record(kind, *args, **kwargs):
            if kind == "record":
                raise OSError("isolated failed transaction")
            return save(kind, *args, **kwargs)
        with patch.object(self.service, "_put", side_effect=fail_record):
            self.assertEqual(self.submit([image["id"]]).status_code, 500)
        q = self.client.get("/api/learning/papers/daily").json()["data"]["questions"][0]
        self.assertFalse(q["attempt"])
        self.assertNotIn("answer", q)
        self.assertEqual(self.submit([image["id"]]).status_code, 200)
        self.impersonation = True
        q = self.client.get("/api/learning/papers/daily").json()["data"]["questions"][0]
        self.assertNotIn("answer_images", q["attempt"])
        self.assertEqual(self.client.get("/api/learning/attempts").json()["data"]["items"][0]["answer_images"], [])
        self.impersonation = False
        legacy = self.submit(q=self.another, answer_text="旧文本", version=1, operation="legacy-text")
        self.assertEqual(legacy.status_code, 200)
        replay = self.submit([], q=self.another, answer_text="旧文本", version=1, operation="legacy-text")
        self.assertEqual(replay.json()["data"]["version"], 2)

    def test_sharing_image_bound_to_assigned_batch_and_submitted_history(self):
        self.sharing_allowed = False
        self.assertEqual(self.upload(batch="batch").status_code, 403)
        self.sharing_allowed = True
        self.assertEqual(self.upload(batch="batch", q=self.another).status_code, 404)
        image = self.image_receipt(batch="batch")
        self.assertEqual(self.client.get(image["url"]).content, self.image)
        self.assertEqual(self.submit([image["id"]]).status_code, 403)
        self.current = "ou_admin"
        self.assertEqual(self.client.get(image["url"]).status_code, 403)
        with self.service.transaction() as conn:
            self.assertEqual(resolve_answer_images(self.service, [image["id"]], conn, owner=self.actor,
                batch_id="batch", question_id=self.question["id"]), [image])
            aid = key("batch", self.actor)
            attempt = self.service._get("sharing_attempt", aid, conn)
            attempt.update(submitted_at=learning.stamp(), answers={
                self.question["id"]: {"text": "", "answer_image_ids": [image["id"]]}})
            self.service._put("sharing_attempt", aid, attempt, conn, False)
        self.assertEqual(self.client.get(image["url"]).content, self.image)
        self.current = "ou_other"
        self.assertEqual(self.client.get(image["url"]).status_code, 403)
        self.current = self.actor
        self.assertEqual(self.upload(batch="batch").status_code, 409)
        with self.service.transaction() as conn:
            attempt.update(ticket="replacement", submitted_at="", answers={})
            self.service._put("sharing_attempt", aid, attempt, conn, False)
            with self.assertRaises(learning.LearningError):
                resolve_answer_images(self.service, [image["id"]], conn, owner=self.actor,
                    batch_id="batch", question_id=self.question["id"])
        self.assertEqual(self.client.get(image["url"]).status_code, 403)
