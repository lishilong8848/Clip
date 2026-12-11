"""Explicit, fill-empty-only drill sync. No scheduler or notification hooks."""
from __future__ import annotations

from collections import Counter
from contextlib import closing, contextmanager
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import time
import uuid

from . import dingtalk_drill as drill


class Conflict(ValueError):
    pass


class Refused(ValueError):
    """Known rejection before a record could be written."""


class TargetPermissionRequired(Refused):
    """The Feishu application needs explicit permission to the destination."""


def digest(value):
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


class DrillTarget:
    def __init__(self, service):
        self.service = service
        node = self.request("GET", "wiki/v2/spaces/get_node", params={"token": drill.WIKI}).get("node", {})
        self.base = node.get("obj_token", "")
        if node.get("obj_type") not in {"bitable", "base"} or not re.fullmatch("[a-zA-Z0-9]+", self.base):
            raise ValueError("指定飞书知识库节点未解析为多维表。")
        self.path = f"bitable/v1/apps/{self.base}/tables/{drill.TABLE}/"

    def request(self, method, path, *, params=None, body=None):
        try:
            headers = self.service._auth_headers()
        except Exception:
            raise Refused("灯塔飞书鉴权暂不可用，请检查应用配置后重试。") from None
        result = self.service._request_payload(method, "https://open.feishu.cn/open-apis/" + path,
            context="演练问题同步", headers=headers, params=params,
            json_payload=body, retries=1 if method == "GET" else 0)
        if result.get("code") in (1254302, 1254301, 99991672):
            raise TargetPermissionRequired(f"飞书拒绝访问指定演练表（{result['code']}）。请为灯塔应用授予目标表权限。")
        if result.get("code") != 0 or not isinstance(result.get("data"), dict):
            raise ValueError(f"飞书返回异常（{result.get('code', '缺少状态码')}），请核对后重试。")
        return result["data"]

    def all(self, resource, *, key=None):
        items, seen = [], set()
        params = {"page_size": 500}
        if resource == "records":
            params["field_names"] = json.dumps([drill.KEY, *drill.MAPPING.values(), "风险等级"], ensure_ascii=False)
            if key is not None:
                params["filter"] = f"CurrentValue.[{drill.KEY}] = " + json.dumps(key, ensure_ascii=False)
        while True:
            page = self.request("GET", self.path + resource, params=params)
            if not isinstance(page.get("items"), list) or type(page.get("has_more")) is not bool:
                raise ValueError("飞书分页数据不完整。")
            items.extend(page["items"])
            if not page["has_more"]:
                return items
            token = page.get("page_token")
            if not token or token in seen:
                raise ValueError("飞书分页游标异常。")
            params["page_token"] = token
            seen.add(token)

    def get(self, record_id):
        if not re.fullmatch("rec[A-Za-z0-9]+", record_id):
            raise ValueError("飞书记录标识无效。")
        return self.request("GET", self.path + "records/" + record_id)["record"]

    def write(self, key, fields, record_id):
        from .portal_service import external_real_write_guard
        from upload_event_module.services.feishu_service import _stable_uuid4_client_token
        guard = external_real_write_guard()
        if not guard["real_write_allowed"]:
            raise Refused(guard["reason"])
        if record_id:
            data = self.request("PUT", self.path + "records/" + record_id, body={"fields": fields})
        else:
            token = _stable_uuid4_client_token(digest([self.base, drill.TABLE, key]))
            data = self.request("POST", self.path + "records", params={"client_token": token}, body={"fields": fields})
        return data["record"]["record_id"]


def matches(record, item, schema):
    fields = record["fields"]
    if drill.key_text(fields.get(drill.KEY)).strip() != item["key"]:
        return False
    for name, desired in item["fields"].items():
        actual = fields.get(name)
        kind = schema[name]["type"]
        if kind == 1:
            actual = drill.key_text(actual)
        if actual != desired:
            return False
    return True


class DrillSync:
    namespace = "dingtalk_drill_preview"
    receipts = "dingtalk_drill_pending"

    def __init__(self, store, connect):
        self.store, self.connect = store, connect

    @contextmanager
    def exclusive(self):
        # A separate DB serializes portal workers without locking business tables.
        path = Path(self.store.db_path).with_name("dingtalk_sync_lock.sqlite3")
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=0)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    raise Conflict("另一项演练同步正在办理，请稍后再试。") from None
                raise
            yield

    @staticmethod
    def result(job):
        rows = job["rows"]
        counts = Counter(row["action"] for row in rows)
        outcomes = Counter(row.get("outcome") for row in rows if row.get("done") and row.get("outcome"))
        return {k: job[k] for k in ("id", "rows", "status", "expires", "source_sha256")} | {
            "counts": dict(counts), "outcomes": dict(outcomes),
            "remaining": sum(row["action"] in ("create", "fill") and not row.get("done") for row in rows)}

    def preview(self, owner, scopes, content):
        source = drill.read_export(content)
        remote = self.connect()
        schema = drill.validate_schema(remote.all("fields"))
        rows = drill.plan(source, schema, drill.target_index(remote.all("records")), scopes)
        job = {"id": uuid.uuid4().hex, "status": "preview", "rows": rows, "expires": time.time() + 1800,
               "schema": digest(schema), "base": remote.base, "source_sha256": sha256(content).hexdigest()}
        with self.exclusive():
            self.store.put_document(self.namespace, owner, job)
        return self.result(job)

    def current(self, owner, scopes, *, include_expired=False):
        job = self.store.get_document(self.namespace, owner)
        if job and (include_expired or job["expires"] > time.time()) and all(
                drill.in_scope(row["building"], scopes) for row in job["rows"]):
            return self.result(job)
        return None

    def confirm(self, owner, scopes, preview_id):
        with self.exclusive():
            job = self.store.get_document(self.namespace, owner)
            if not job or job["id"] != preview_id or job["expires"] <= time.time():
                raise Conflict("预览已失效，请重新预览。")
            if any(not drill.in_scope(row["building"], scopes) for row in job["rows"]):
                raise Conflict("楼栋权限已变化，请重新预览。")
            if job["status"] == "complete":
                return self.result(job)
            remote = self.connect()
            schema = drill.validate_schema(remote.all("fields"))
            if remote.base != job["base"] or digest(schema) != job["schema"]:
                raise Conflict("目标或字段已变化，请重新预览。")
            index = drill.target_index(remote.all("records"))
            for item in job["rows"]:
                if item["action"] not in ("create", "fill") or item.get("done"):
                    continue
                try:
                    targets = index.get(item["key"], [])
                    if item["action"] == "create" and not targets:
                        targets = drill.target_index(remote.all("records", key=item["key"])).get(item["key"], [])
                    self.apply(remote, schema, item, targets)
                except Conflict as exc:
                    item.update(action="conflict", reason=str(exc))
                except Exception:
                    job["status"] = "partial"
                    self.store.put_document(self.namespace, owner, job)
                    raise
                self.store.put_document(self.namespace, owner, job)
            job["status"] = "complete"
            self.store.put_document(self.namespace, owner, job)
            return self.result(job)

    def apply(self, remote, schema, item, targets):
        key = item["key"]
        if len(targets) > 1:
            raise Conflict("确认时发现飞书重键")
        receipt_key = digest([remote.base, drill.TABLE, key])
        pending = self.store.get_document(self.receipts, receipt_key) or {}
        expected = item.get("record")
        found = targets[0]["record_id"] if targets else None
        if found and expected and found != expected:
            raise Conflict("原记录已被替换，请重新预览")
        if expected and not found:
            raise Conflict("原记录已移动或问题编码改变")
        if pending.get("id") and found and pending["id"] != found:
            raise Conflict("回执记录与问题编码不一致，请人工核对")
        record_id = found or pending.get("id")
        if record_id:
            record = remote.get(record_id)
            if matches(record, item, schema):
                item.update(done=True, outcome="verified", reason="已按问题编码回读一致")
                self.store.put_document(self.receipts, receipt_key, {})
                return
            if not expected or drill.key_text(record["fields"].get(drill.KEY)).strip() != key:
                raise Conflict("新增目标已存在或公式尚未生成预期编码，请重新预览")
            if any(not drill.empty(record["fields"].get(name)) for name in item["fields"]):
                raise Conflict("预览后目标字段已有值，请重新预览")
        if pending and not record_id:
            raise Conflict("上次新增结果尚未查到，请核对原请求后重新预览")
        if not expected:
            # Persist before dispatch. A lost response or process restart must not issue a second create.
            self.store.put_document(self.receipts, receipt_key, {"key": key})
        try:
            record_id = remote.write(key, item["fields"], expected)
        except Refused:
            if not expected:
                self.store.put_document(self.receipts, receipt_key, {})
            raise
        if not expected:
            self.store.put_document(self.receipts, receipt_key, {"id": record_id})
        elif record_id != expected:
            raise ValueError("飞书回执与原记录标识不一致，请核对后重试。")
        if not matches(remote.get(record_id), item, schema):
            raise ValueError("飞书写入已返回，回读尚未一致。请稍后重试原预览。")
        if not expected:
            self.store.put_document(self.receipts, receipt_key, {})
        item.update(done=True, outcome="written", reason="写入后回读一致")
