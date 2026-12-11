"""Host-side scheduled drill exports. Only fresh downloads can become sync inputs."""
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import logging
from pathlib import Path
import sqlite3
import threading
import time

from . import dingtalk_drill as drill
from . import dingtalk_export
from .dingtalk_sync import Conflict, TargetPermissionRequired


def can_automate(auth, profile, scopes):
    return bool(profile.get("enabled") and profile.get("role") == "admin"
                and "dingtalk_sync" in (profile.get("modules") or [])
                and ("ALL" in scopes or auth._has_full_scope_access(list(scopes))))


def automation_scopes(auth, owner):
    if not owner:
        return set()
    scopes = set(auth.scopes_for_open_id(owner))
    return scopes if can_automate(auth, auth.account_profile(owner), scopes) else set()


class DrillAutomation:
    def __init__(self, sync, runtime):
        self.sync, self.runtime = sync, runtime
        self.stop_event, self.wake = threading.Event(), threading.Event()
        self.thread = None

    @property
    def directory(self):
        return Path(self.runtime.state_store.db_path).parent / "dingtalk_automation"

    @staticmethod
    def default():
        return dict(owner="", enabled=False, interval_minutes=30, state="idle", message="尚未开启",
                    busy=False, last_run=0, next_run=0, last_counts={}, last_outcomes={},
                    review_id="", action="", authorized=False)

    @contextmanager
    def settings(self, *, read_only=False):
        path = self.directory / "settings.sqlite3"
        if read_only and not path.exists():
            yield self.default()
            return
        if not read_only:
            self.directory.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(path, timeout=3)) as db:
            if read_only:
                if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='settings'").fetchone():
                    yield self.default()
                    return
            else:
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY, value TEXT NOT NULL)")
            row = db.execute("SELECT value FROM settings WHERE id=1").fetchone()
            state = self.default()
            if row:
                state.update(json.loads(row[0]))
            if read_only:
                yield state
                return
            before = state.copy()
            yield state
            if state != before:
                db.execute("INSERT OR REPLACE INTO settings VALUES (1,?)", (json.dumps(state),))
            db.commit()

    def status(self, viewer=None):
        with self.settings(read_only=True) as state:
            return {k: v for k, v in state.items() if k not in ("owner", "action", "review_id")} | {
                "owned_by_viewer": bool(viewer and state["owner"] == viewer),
                "has_review": bool(state["review_id"]),
            }

    def review(self, viewer):
        scopes = self.scopes(viewer)
        with self.settings(read_only=True) as state:
            owner, review_id = state["owner"], state["review_id"]
        if not owner or not review_id:
            raise Conflict("还没有可查看的自动同步回执。")
        preview = self.sync.current("auto:" + owner, scopes, include_expired=True)
        if not preview or preview["id"] != review_id:
            raise Conflict("自动同步结果正在更新，请稍后重新查看。")
        return preview

    def scopes(self, owner):
        scopes = automation_scopes(self.runtime.auth_manager, owner)
        if not scopes:
            raise PermissionError("账号缺少全域钉钉文档同步管理权限。")
        return scopes

    def configure(self, owner, enabled, interval_minutes):
        self.scopes(owner)
        if type(enabled) is not bool or type(interval_minutes) is not int or not 15 <= interval_minutes <= 1440:
            raise ValueError("同步间隔应为 15 至 1440 整分钟。")
        with self.settings() as state:
            if enabled:
                if state["owner"] != owner or not state["authorized"]:
                    raise Conflict("请先使用自己的钉钉账号完成主机授权验证。")
                if state["busy"]:
                    raise Conflict("当前任务正在执行。")
                state.update(enabled=True, interval_minutes=interval_minutes, next_run=time.time(),
                             state="ready", message="定时同步已开启")
            else:
                state.update(enabled=False, next_run=0, interval_minutes=interval_minutes)
                if not state["busy"]:
                    state.update(state="idle", message="定时同步已关闭")
        self.wake.set()
        return self.status(owner)

    def authorize(self, owner):
        return self.queue(owner, "authorize")

    def run_now(self, owner):
        return self.queue(owner, "sync")

    def queue(self, owner, action):
        self.scopes(owner)
        with self.settings() as state:
            if state["busy"]:
                raise Conflict("程序主机上已有钉钉任务。")
            if state["owner"] != owner:
                if state["enabled"]:
                    raise Conflict("请先关闭原账号的定时同步，再切换授权账号。")
                state.update(owner=owner, authorized=False, last_counts={}, last_outcomes={}, last_run=0, review_id="")
            if action == "sync" and not state["authorized"]:
                raise Conflict("请先在程序主机验证钉钉授权。")
            state.update(action=action, busy=True, state="queued", message="任务已受理")
        self.wake.set()
        return self.status(owner)

    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread = threading.Thread(target=self.loop, name="dingtalk-drill-export", daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.wake.set()

    def loop(self):
        while not self.stop_event.is_set():
            self.wake.clear()
            try:
                self.tick()
            except Exception as exc:
                logging.getLogger(__name__).warning("钉钉同步调度异常 (%s)", type(exc).__name__)
            self.wake.wait(30)

    def tick(self):
        with self.settings(read_only=True) as state:
            if not state["busy"] and not (state["enabled"] and state["next_run"] <= time.time()):
                return
        # OS releases this SQLite lock even if the process exits mid-export.
        with closing(sqlite3.connect(self.directory / "worker.sqlite3", timeout=0)) as lock:
            try:
                lock.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                    return
                raise
            with self.settings() as state:
                if state["state"] == "authorizing":
                    state.update(busy=False, action="", authorized=False, enabled=False, next_run=0,
                                 state="needs_auth", message="主机授权中断，请重新扫码。")
                    return
                manual = bool(state["action"])
                if not manual and not (state["enabled"] and state["next_run"] <= time.time()):
                    if state["busy"]:
                        state.update(busy=False, state="idle", message="已停止定时同步")
                    return
                owner = state["owner"]
                login = state["action"] == "authorize"
                state.update(busy=True, state="authorizing" if login else "running",
                             message="请在程序主机完成钉钉授权" if login else "正在下载并核对飞书")
            self.execute(owner, login, manual)

    def execute(self, owner, login, manual):
        preview, result = None, None
        try:
            self.scopes(owner)
            profile = self.directory / "profiles" / sha256(owner.encode()).hexdigest()
            data = dingtalk_export.download(profile, interactive=login)
            scopes = self.scopes(owner)
            if login:
                drill.read_export(data)
                outcome, message = "ready", "已验证该账号可以导出演练问题整表"
            else:
                # Automatic previews cannot replace an operator's pending manual preview.
                key = "auto:" + owner
                preview = self.sync.preview(key, scopes, data)
                with self.settings() as state:
                    proceed = state["owner"] == owner and (manual or state["enabled"])
                if self.stop_event.is_set() or not proceed:
                    raise Conflict("本轮同步已停止。")
                result = self.sync.confirm(key, self.scopes(owner), preview["id"]) if preview["remaining"] else preview
                counts = result["counts"]
                outcome = "waiting_review" if counts.get("conflict") else "success"
                message = "本轮已核对；冲突行待处理" if counts.get("conflict") else "本轮已核对完成"
        except (dingtalk_export.AuthorizationNeeded, PermissionError) as exc:
            outcome, message = "needs_auth", str(exc)
        except TargetPermissionRequired as exc:
            outcome, message = "needs_target_auth", str(exc)
        except ValueError as exc:
            outcome, message = "error", str(exc)
        except Exception as exc:
            outcome, message = "error", "未完成本次导出或同步，请检查主机 Edge、网络和目标表权限。"
            logging.getLogger(__name__).warning("钉钉导出或同步失败 (%s)", type(exc).__name__)
        with self.settings() as state:
            if outcome == "needs_auth" or (login and outcome != "ready"):
                state.update(authorized=False, enabled=False)
            elif outcome == "needs_target_auth":
                state["enabled"] = False
            elif login:
                state["authorized"] = True
            now = time.time()
            state.update(action="", busy=False, state=outcome, message=message,
                         next_run=now + state["interval_minutes"] * 60 if state["enabled"] else 0)
            if not login:
                latest = result or {}
                state.update(last_run=now, last_counts=latest.get("counts", {}),
                             last_outcomes=latest.get("outcomes", {}), review_id=(preview or {}).get("id", ""))
