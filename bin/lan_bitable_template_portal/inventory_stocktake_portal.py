"""Authenticated Lighthouse endpoints for the private stocktake engine."""
import asyncio
import base64
import datetime as dt
import hashlib
import json
import logging
import os
import queue
import secrets
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from fastapi import Request
from fastapi.responses import JSONResponse, Response

from .cabinet_guest import is_cabinet_guest
from .module_access import STOCKTAKE_VIEW_MODULES
from .stocktake_history_release import HISTORY_BYTES, HISTORY_SHA256, SEED_PATH, private_handoff, read_release_seed
from inventory_stocktake_engine.stocktake_authority import bounded_buildings, stocktake_specialties

PREFIX = "/api/inventory-management/stocktake"
WAREHOUSE_BASE = "QmxAbhXNJaA9YKsbfZyclzhGnSd"
RESPONSIBILITY_TABLE = "tblWg8gr341c0HzF"
READ = ("overview", "sheet", "export", "people", "photo", "bulk-status", "sync-status", "pending-quantities")
WRITE = {"generate":"create", "notify":"create", "start":"update", "draft":"update", "confirm":"confirm",
         "refresh-line":"update", "complete":"confirm", "bulk-confirm":"confirm",
         "bulk-undo":"delete", "retry-sync":"update", "photo":"update"}
HEADERS = {"Cache-Control": "private, no-store", "X-Content-Type-Options": "nosniff"}
logger = logging.getLogger(__name__)


class StocktakeUnavailable(RuntimeError):
    """A setup or transition state safe to display on an authenticated page."""


def error(status, message):
    return JSONResponse({"message": message}, status_code=status, headers=HEADERS)


def session_access(controller, runtime, request, mode, *, history_import=False):
    session = controller._current_session(request)
    if not session:
        return error(401, "请先登录")
    user = session.get("user") or {}
    identity = user.get("open_id") or session.get("open_id")
    if (not identity or session.get("is_guest") or is_cabinet_guest(session)
            or session.get("role") in ("guest", "temporary")):
        return error(403, "请使用已获盘点授权的正式账号")
    auth = runtime.auth_manager
    from .portal_auth import topic_execution
    delegated = topic_execution(auth, session)
    profile = auth.account_profile(identity)
    grants = set(delegated.modules if delegated is not None else profile.get("modules") or ())
    if not grants.intersection(STOCKTAKE_VIEW_MODULES):
        return error(403, "当前账号没有盘点权限")
    buildings = bounded_buildings(auth.session_scopes(session))
    if not buildings:
        return error(403, "未配置可盘点的楼栋")
    if profile.get("enabled") is False:
        return error(403, "当前账号已停用")
    specialties = stocktake_specialties(profile)
    if specialties == []:
        return error(403, "请核对账号的盘点专业范围")
    impersonating = bool(session.get("impersonation") or session.get("source") == "admin_impersonation")
    actions = ["read"]
    if not impersonating and ("inventory_stocktake" in grants or "inventory_stocktake_export" in grants):
        actions.append("export")
    write_actions = []
    if mode in ("fixture", "active") and delegated is None and not impersonating:
        write_actions = [action for action in ("create", "update", "confirm", "delete")
                         if "inventory_stocktake_manage" in grants or "inventory_stocktake_" + action in grants]
        actions.extend(write_actions)
    # A rule-based principal makes the same action and building scope effective in
    # the browser, in the engine and in the saved owner of a queued operation.
    rule = {"id": "lighthouse-stocktake", "effect": "allow", "module": "stocktake",
            "actions": actions, "buildings": buildings, "specialties": specialties}
    if specialties and "inventory_stocktake_manage" in grants and delegated is None and not impersonating:
        rule["id"] = "lighthouse-stocktake-manage"
    principal = {"role": "building_admin", "accountId": identity, "displayName": user.get("name") or "",
                 "purchaseBuilding": buildings[0], "buildings": buildings,
                 "effectiveAuthorization": {"mode": "independent",
                     "baseline": {"nativeRole": None, "pages": [], "rules": [rule]},
                     "overrides": {"rules": [], "allowPages": [], "denyPages": []}}}
    if specialties is not None:
        principal["specialties"] = specialties
    if "confirm" in write_actions and "update" in write_actions and auth.is_admin(session):
        principal["lighthouseStocktakeBalance"] = True
    if (delegated is None and request.method == "GET" and request.query_params.get("browse") == "1"
            and request.url.path in {PREFIX + "/" + name for name in ("sheet", "overview", "photo", "pending-quantities")}):
        principal["lighthouseStocktakeBrowse"] = True
    access = {"principal": principal, "allowedBuildings": buildings, "actions": actions,
              "canManage": bool(write_actions), "mode": mode}
    if history_import:
        access["canImportHistory"] = mode == "readonly" and delegated is None and not impersonating and auth.is_admin(session)
    return access


def install_frozen_history(target, content):
    if len(content) != HISTORY_BYTES or hashlib.sha256(content).hexdigest() != HISTORY_SHA256:
        raise ValueError("文件与全景停写时核验的盘点快照不一致")
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=target.parent, prefix=target.name + ".")
    temp = Path(name)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        try:
            if os.name == "nt":
                temp.rename(target)  # Windows rename refuses to replace an existing file.
            else:
                os.link(temp, target)
        except FileExistsError:
            with target.open("rb") as current:
                if hashlib.file_digest(current, "sha256").hexdigest() != HISTORY_SHA256:
                    raise FileExistsError("此灯塔已有其他盘点账本，无法覆盖") from None
    finally:
        temp.unlink(missing_ok=True)


def readonly_ledger(data_dir):
    from upload_event_module.utils import DATA_DIR

    existing = data_dir / "inventory-stocktake-ledger.json"
    if existing.is_file() or data_dir != Path(DATA_DIR).resolve():
        return existing
    # The installed ledger lives outside the portable update tree.
    root = Path(os.environ.get("LOCALAPPDATA") or Path.home() / ".local" / "share")
    installation = hashlib.sha256(os.fsencode(os.path.normcase(str(data_dir)))).hexdigest()[:24]
    return root / "ClipFlow" / "stocktake-history" / installation / existing.name


def frozen_history_source(data_dir):
    configured = os.environ.get("STOCKTAKE_HISTORY_SOURCE", "").strip()
    if configured:
        source = Path(configured)
        if not source.is_absolute() or source.name != "inventory-stocktake-ledger.json":
            logger.warning("盘点历史交接路径应为私有目录中的原始账本绝对路径")
            return None
        return source
    from upload_event_module.utils import DATA_DIR
    if data_dir == Path(DATA_DIR).resolve():
        return private_handoff()
    return None


def production_stocktake_mode(data_dir):
    from public_access.provisioning import local_host, read_deployment
    from upload_event_module.utils import DATA_DIR
    from .portal_service import external_real_write_guard

    if data_dir != Path(DATA_DIR).resolve() or not external_real_write_guard()["real_write_allowed"]:
        return "readonly"
    try:
        profile, _ = read_deployment()
        return "active" if local_host(profile["deployment_host"]) else "readonly"
    except (OSError, ValueError, KeyError):
        return "readonly"


def restore_frozen_history(source, target, release_seed=None):
    if target.exists():
        return
    if source is not None:
        try:
            with source.open("rb") as snapshot:
                install_frozen_history(target, snapshot.read(HISTORY_BYTES + 1))
            logger.info("已自动接入私有交接目录中的全景盘点历史")
            return
        except FileNotFoundError:
            pass
        except (OSError, ValueError) as exc:
            logger.warning("盘点历史私有交接暂不可用 (%s)", type(exc).__name__)
    if release_seed is not None and not target.exists():
        try:
            content = read_release_seed(release_seed)
            if content is not None:
                install_frozen_history(target, content)
                logger.info("已自动接入更新包中的全景盘点历史")
        except (OSError, RuntimeError, ValueError, ImportError) as exc:
            logger.warning("盘点历史加密交接暂未接入 (%s)", type(exc).__name__)


class Engine:
    def __init__(self, ledger, mode, runtime):
        self.ledger = Path(ledger)
        self.runtime = runtime
        self.credential_digest = None
        self.app_id = None
        self.mode = mode
        self.package = Path(__file__).resolve().parents[1] / "inventory_stocktake_engine"
        self.lock = threading.Lock()
        self.process = None
        self.port = None
        self.secret = None
        self.effective_mode = None
        self._assignment_cache = None
        self.closed = False

    def _drain_current(self):
        if self.process and self.process.poll() is None and not self.process.stdin.closed:
            self.process.stdin.close()

    def _assignments(self):
        from inventory_stocktake_engine.reminder_authority import assigned_roster
        now = time.monotonic()
        app = self.app_id
        base = os.environ.get('FEISHU_WAREHOUSE_MANAGER_APP_TOKEN') or os.environ.get('FEISHU_WAREHOUSE_APP_TOKEN') or WAREHOUSE_BASE
        table = os.environ.get('FEISHU_WAREHOUSE_MANAGER_TABLE_ID') or RESPONSIBILITY_TABLE
        key = (app, base, table)
        previous = self._assignment_cache
        if previous and previous[0] == key and now < previous[1]:
            return previous[2]
        value = assigned_roster(self.runtime.auth_manager, app, base, table, self.runtime.service)
        self._assignment_cache = (key, now+240, value)
        return value

    def maintain(self, *, manual=False):
        _, _, effective_mode = self.connect()
        if effective_mode == "active" and os.environ.get("STOCKTAKE_ENGINE_REMINDERS", "true") == "true":
            from inventory_stocktake_engine.reminder_authority import refresh_reminder_roster
            local = dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))
            if not manual and local.day < 15 and 'STOCKTAKE_ENGINE_REMINDERS' not in os.environ:
                return
            # Roster validation and atomic publication run off the request path.
            # The child rejects a missing, expired or other-app roster.
            try:
                result = refresh_reminder_roster(self.runtime.auth_manager,
                    os.environ.get("STOCKTAKE_ENGINE_NOTICE_RESPONSIBILITIES"),
                    self.ledger.parent / "stocktake-reminder-authority.json", self.app_id,
                    source=self._assignments, escalation=(local.day,local.hour) >= (25,9))
                if result['state'] != 'ready' or not result['recipients']:
                    logger.warning("盘点提醒暂无已授权接收人，请检查楼栋责任人和盘点查看权限")
            except Exception as exc:
                logger.warning("盘点提醒名单暂不可用 (%s)", type(exc).__name__)

    def connect(self):
        with self.lock:
            if self.closed:
                raise RuntimeError("host closing")
            credentials = {}
            credential_digest = None
            if self.mode == "active":
                from .portal_auth import config as portal_config
                from .portal_service import external_real_write_guard
                if not external_real_write_guard()["real_write_allowed"]:
                    self._drain_current()
                    raise StocktakeUnavailable("灯塔的正式写入开关已关闭，盘点写入服务尚未接管")
                try:
                    app_id, secret = portal_config.refresh_credentials()
                except Exception:
                    self._drain_current()
                    raise StocktakeUnavailable("无法读取灯塔飞书应用配置，盘点引擎已暂停接单") from None
                if not app_id or not secret:
                    self._drain_current()
                    raise StocktakeUnavailable("灯塔尚未配置有效的飞书应用，盘点引擎已暂停接单")
                credentials = {"LIGHTHOUSE_QT_FEISHU_APP_ID": app_id, "LIGHTHOUSE_QT_FEISHU_APP_SECRET": secret}
                credential_digest = hashlib.sha256(json.dumps([app_id, secret]).encode()).digest()
                if self.credential_digest != credential_digest:
                    self._drain_current()
            if self.process is not None and self.process.poll() is None:
                if self.process.stdin.closed:
                    raise StocktakeUnavailable("盘点引擎正在完成旧请求并切换配置，请稍后刷新状态")
                return self.port, self.secret, self.effective_mode
            if self.mode == "readonly" and not self.ledger.is_file():
                raise StocktakeUnavailable("这台灯塔处于只读模式，尚未安装盘点历史快照")
            from inventory_stocktake_engine.unpack_runtime import unpack_released_runtime
            proof = json.loads((self.package / "runtime-bundle-proof.json").read_text(encoding="utf8"))
            runtime = unpack_released_runtime(self.package, self.ledger.parent / "stocktake-runtime-cache", proof)
            secret = secrets.token_hex(32)
            # Only pass settings required by this engine, never the full portal environment.
            env = {k: v for k, v in os.environ.items() if k.upper() in {
                "SYSTEMROOT", "WINDIR", "SYSTEMDRIVE", "PATH", "TEMP", "TMP", "LOCALAPPDATA", "USERPROFILE",
                "PROGRAMFILES", "PROGRAMFILES(X86)",
                "CHROME_PATH", "EDGE_PATH", "DUTY_SCREENSHOT_BROWSER_PATH", "SCREENSHOT_BROWSER_PATH"}
                or (self.mode == "active" and not k.upper().endswith(("_APP_ID", "_APP_SECRET", "_ACCESS_TOKEN", "_REFRESH_TOKEN"))
                    and k.startswith(("STOCKTAKE_ENGINE_", "FEISHU_WAREHOUSE_",
                    "FEISHU_STOCKTAKE_", "FEISHU_PERSONNEL_", "FEISHU_ACTIVE_EMPLOYEE_", "FEISHU_ORG_",
                    "FEISHU_ORGANIZATION_", "INVENTORY_INBOUND_PHOTO_")))}
            if self.mode == "active":
                from . import personnel_source
                warehouse_base = WAREHOUSE_BASE
                defaults = {
                    "STOCKTAKE_ENGINE_FEISHU_READ": "true",
                    "STOCKTAKE_ENGINE_AUTO_GENERATE": "true",
                    "STOCKTAKE_ENGINE_REMINDERS": "true",
                    "STOCKTAKE_ENGINE_RESULT_SYNC": "true",
                    "FEISHU_WAREHOUSE_INVENTORY_TABLE_ID": "tblpVtCm9X0YYcdN",
                    "FEISHU_WAREHOUSE_INBOUND_TABLE_ID": "tblZh4wODXl6u3oD",
                    "FEISHU_WAREHOUSE_OUTBOUND_TABLE_ID": "tblUBmchdnY9G3Lx",
                    "FEISHU_STOCKTAKE_RESULTS_BASE": warehouse_base,
                    "FEISHU_STOCKTAKE_RESULTS_TABLE": "tblAoZ4ngXT22mVU",
                }
                if not env.get("FEISHU_WAREHOUSE_SOURCE_URL"):
                    defaults["FEISHU_WAREHOUSE_APP_TOKEN"] = warehouse_base
                if not any(key.startswith(("FEISHU_ACTIVE_EMPLOYEE_", "FEISHU_PERSONNEL_MOVEMENT_", "FEISHU_ORG_", "FEISHU_ORGANIZATION_"))
                           and key.endswith(("_SOURCE_URL", "_TABLE_ID", "_APP_TOKEN", "_WIKI_TOKEN")) and value
                           for key, value in env.items()):
                    defaults["FEISHU_ACTIVE_EMPLOYEE_APP_TOKEN"] = personnel_source.APP_TOKEN
                    defaults["FEISHU_ACTIVE_EMPLOYEE_TABLE_ID"] = personnel_source.TABLE_ID
                for key, value in defaults.items():
                    env.setdefault(key, value)
                if env['STOCKTAKE_ENGINE_REMINDERS'] == 'true' and not env.get('STOCKTAKE_ENGINE_PUBLIC_URL'):
                    try:
                        from public_access.provisioning import read_deployment
                        env['STOCKTAKE_ENGINE_PUBLIC_URL'] = read_deployment()[1].public_url
                    except (OSError, KeyError, ValueError):
                        logger.warning("盘点卡片缺少 HTTPS 地址，仍正常调度盘点生成")
            env.update(credentials)
            env.update(STOCKTAKE_ENGINE_MODE=self.mode, STOCKTAKE_ENGINE_PORT="0", STOCKTAKE_ENGINE_KEY=secret,
                       STOCKTAKE_ENGINE_RUNTIME=str(runtime), STOCKTAKE_ENGINE_STORE=str(self.ledger),
                       STOCKTAKE_ENGINE_SUPERVISED="1",
                       STOCKTAKE_ENGINE_NOTICE_PRINCIPALS=str(self.ledger.parent / "stocktake-reminder-authority.json"))
            process = subprocess.Popen([str(runtime / "node.exe"), str(self.package / "engine.cjs")],
                cwd=self.ledger.parent, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            ready = queue.Queue(maxsize=1)

            def read_output():
                announced = False
                for line in process.stdout:
                    if announced:
                        continue
                    try:
                        info = json.loads(line)
                    except (ValueError, UnicodeError):
                        continue
                    if isinstance(info, dict) and info.get("ready") is True:
                        ready.put(info)
                        announced = True
                if not announced:
                    ready.put(None)

            threading.Thread(target=read_output, daemon=True).start()
            try:
                result = ready.get(timeout=60)
                if (not result or result.get("mode") != self.mode or result.get("stocktakeRelease") != proof["releaseId"]
                        or not 0 < int(result["port"]) <= 65535 or int(result["port"]) == 3001):
                    raise RuntimeError("stocktake engine not ready")
                effective = result.get("effectiveMode")
                if effective != self.mode and not (effective == "readonly" and result.get("readOnlyReason") == "unverified-ledger"):
                    raise RuntimeError("stocktake engine mode mismatch")
                self.port, self.secret, self.process = int(result["port"]), secret, process
                self.effective_mode = effective
                self.credential_digest = credential_digest
                self.app_id = credentials.get("LIGHTHOUSE_QT_FEISHU_APP_ID")
                return self.port, self.secret, self.effective_mode
            except Exception:
                process.stdin.close()
                if process.poll() is None:
                    process.terminate()
                process.wait(timeout=10)
                raise

    def close(self):
        with self.lock:
            self.closed = True
            if self.process is None:
                return
            self._drain_current()
            try:
                self.process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                # The child retains the writer lease while draining queued work.
                logger.warning("盘点任务尚在排空，等待引擎释放写入锁")


def install_inventory_stocktake_portal(app, controller, runtime, *, engine=None, mode=None):
    mode = mode or os.environ.get("STOCKTAKE_ENGINE_MODE")
    data_dir = Path(runtime.state_store.db_path).resolve().parent if engine is None else None
    mode = mode or (production_stocktake_mode(data_dir) if data_dir is not None else engine.mode)
    if mode not in {"readonly", "fixture", "active"}:
        raise ValueError("Unknown stocktake mode")
    history_source = release_seed = None
    if engine is None:
        ledger = readonly_ledger(data_dir)
        if mode != "fixture":
            from upload_event_module.utils import DATA_DIR

            history_source = frozen_history_source(data_dir)
            candidate = Path(__file__).with_name(SEED_PATH.name)
            if data_dir == Path(DATA_DIR).resolve() and candidate.is_file():
                release_seed = candidate
        if mode == "fixture":
            ledger = data_dir / "stocktake-fixture" / ledger.name
        engine = Engine(ledger, mode, runtime)
    client = httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=90)
    history_task = None
    last_history_attempt = None

    def schedule_history_restore():
        nonlocal history_task, last_history_attempt
        if (history_source is None and release_seed is None) or engine.ledger.exists():
            return None
        if history_task is not None and not history_task.done():
            return history_task
        now = time.monotonic()
        if last_history_attempt is not None and now - last_history_attempt < 30:
            return None
        last_history_attempt = now
        history_task = asyncio.create_task(asyncio.to_thread(restore_frozen_history, history_source, engine.ledger, release_seed))
        return history_task

    async def wait_for_history_restore():
        task = schedule_history_restore()
        if task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=2)
            except asyncio.TimeoutError:
                pass

    async def connect_after_history():
        await wait_for_history_restore()
        if mode == "active" and (history_source is not None or release_seed is not None) and not engine.ledger.is_file():
            raise StocktakeUnavailable("盘点历史正在接入或尚未核验，暂未创建新账本")
        return await asyncio.to_thread(engine.connect)

    def recheck_access(request, effective, *, history_import=False):
        from .portal_auth import request_profile_read
        # The GET middleware may still cache the grant used before the wait.
        with request_profile_read(runtime.auth_manager):
            return session_access(controller, runtime, request, effective, history_import=history_import)

    @app.get(PREFIX + "/session", include_in_schema=False)
    async def stocktake_session(request: Request):
        missing = mode == "readonly" and not engine.ledger.is_file()
        access = await asyncio.to_thread(session_access, controller, runtime, request, mode, history_import=missing)
        if missing and not isinstance(access, Response):
            await wait_for_history_restore()
            if engine.ledger.is_file():
                access.pop("canImportHistory", None)
            else:
                access["historyMissing"] = True
                if history_task is not None and not history_task.done():
                    access["historyRestoring"] = True
                    access.pop("canImportHistory", None)
        if not isinstance(access, Response) and mode != "readonly":
            try:
                _, _, effective = await connect_after_history()
            except StocktakeUnavailable as exc:
                return error(503, str(exc))
            except (OSError, RuntimeError, ValueError, queue.Empty, subprocess.SubprocessError) as exc:
                logger.warning("盘点会话尚未就绪 (%s)", type(exc).__name__)
                return error(503, "盘点服务暂未就绪，请稍后重新读取")
            access = await asyncio.to_thread(recheck_access, request, effective)
            if effective != mode and not isinstance(access, Response):
                access["readOnlyReason"] = "unverified-ledger"
        return access if isinstance(access, Response) else JSONResponse(access, headers=HEADERS)

    import_lock = asyncio.Lock()

    @app.post(PREFIX + "/history-snapshot", include_in_schema=False)
    async def import_history(request: Request):
        access = await asyncio.to_thread(recheck_access, request, mode, history_import=True)
        if isinstance(access, Response):
            return access
        if not access.get("canImportHistory"):
            return error(403, "仅本人登录的盘点管理员可在只读实例接入历史快照")
        try:
            origin = urlsplit(request.headers.get("origin") or request.headers.get("referer") or "")
            site = urlsplit(controller._request_base_url(request))
        except ValueError:
            return error(403, "提交来源无效")
        if (origin.scheme, origin.netloc.lower()) != (site.scheme, site.netloc.lower()) or request.headers.get("sec-fetch-site") == "cross-site":
            return error(403, "不允许跨来源接入快照")
        if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/octet-stream":
            return error(415, "请选择原始盘点快照文件")
        if import_lock.locked():
            return error(409, "另一份快照正在核对，请稍后刷新")
        async with import_lock:
            body = bytearray()
            async for part in request.stream():
                if len(body) + len(part) > HISTORY_BYTES:
                    return error(413, "快照大小超出原始文件")
                body.extend(part)
            fresh = await asyncio.to_thread(recheck_access, request, mode, history_import=True)
            if isinstance(fresh, Response):
                return fresh
            if not fresh.get("canImportHistory") or fresh["principal"]["accountId"] != access["principal"]["accountId"]:
                return error(403, "盘点导入权限已变化")
            try:
                await asyncio.to_thread(install_frozen_history, engine.ledger, body)
            except ValueError as exc:
                return error(422, str(exc))
            except FileExistsError as exc:
                return error(409, str(exc))
            except OSError:
                return error(503, "盘点历史快照保存失败，请核对灯塔数据目录")
        return JSONResponse({"installed": True}, headers=HEADERS)

    def endpoint(action, method):
        async def forward(request: Request):
            access = await asyncio.to_thread(session_access, controller, runtime, request, mode)
            if isinstance(access, Response):
                return access
            needed = WRITE[action] if method == "POST" else "export" if action == "export" else "read"
            if needed not in access["actions"]:
                return error(403, "当前账号或实例没有这项盘点操作权限")
            body = None
            headers = {}
            if method == "POST":
                try:
                    source = urlsplit(request.headers.get("origin") or request.headers.get("referer") or "")
                    expected = urlsplit(controller._request_base_url(request))
                except ValueError:
                    return error(403, "提交来源无效")
                if (source.scheme, source.netloc.lower()) != (expected.scheme, expected.netloc.lower()) or request.headers.get("sec-fetch-site") == "cross-site":
                    return error(403, "不允许跨来源提交盘点")
                limit = (11 if action == "photo" else 4) * 1024 * 1024
                body = bytearray()
                async for part in request.stream():
                    if len(body) + len(part) > limit:
                        return error(413, "盘点请求或图片过大")
                    body.extend(part)
                headers["content-type"] = request.headers.get("content-type", "")
            try:
                port, secret, effective = await connect_after_history()
                if action == 'notify' and effective == 'active':
                    await asyncio.to_thread(engine.maintain, manual=True)
                if method == "POST" and effective == "readonly":
                    return error(403, "历史盘点账本仅可查看，尚未核验接管")
                # Uploading a photo or waiting for the engine can outlive a read, export or write grant.
                access = await asyncio.to_thread(recheck_access, request, effective)
                if isinstance(access, Response):
                    return access
                if needed not in access["actions"]:
                    return error(403, "当前账号的盘点授权已变化，请重新读取")
                principal = access["principal"]
                if effective == "readonly" and method == "GET" and action in {"sheet", "overview", "export"} and "specialties" not in principal:
                    principal = {**principal, "lighthouseWholeBuildingHistory": True}
                trusted = json.dumps({"principal": principal}, ensure_ascii=False).encode()
                headers["x-stocktake-principal"] = base64.urlsafe_b64encode(trusted).rstrip(b"=").decode()
                headers["authorization"] = "Bearer " + secret
                async with client.stream(method, f"http://127.0.0.1:{port}{PREFIX}/{action}",
                        params=request.query_params.multi_items(), headers=headers,
                        content=bytes(body) if body is not None else None) as result:
                    payload = bytearray()
                    async for part in result.aiter_bytes():
                        if len(payload) + len(part) > 48 * 1024 * 1024:
                            return error(502, "盘点数据过大，请缩小查询范围")
                        payload.extend(part)
                    return Response(bytes(payload), status_code=result.status_code, headers={
                        **HEADERS, "content-type": result.headers.get("content-type", "application/json")})
            except StocktakeUnavailable as exc:
                return error(503, str(exc))
            except (OSError, RuntimeError, ValueError, queue.Empty, httpx.HTTPError, subprocess.SubprocessError) as exc:
                logger.warning("盘点引擎暂不可用 (%s)", type(exc).__name__)
                return error(503, "盘点数据暂未读到，请稍后重新读取" if method == "GET"
                             else "盘点请求结果暂未核实，请保留草稿并核对原请求")
        return forward

    for method, actions in (("GET", READ), ("POST", WRITE)):
        for action in actions:
            app.add_api_route(PREFIX + "/" + action, endpoint(action, method), methods=[method],
                              name=f"stocktake-{method.lower()}-{action}", include_in_schema=False)

    monitor = None

    async def maintain_active_engine():
        while True:
            try:
                await wait_for_history_restore()
                if (history_source is None and release_seed is None) or engine.ledger.is_file():
                    await asyncio.to_thread(engine.maintain)
            except (OSError, RuntimeError, ValueError, queue.Empty, subprocess.SubprocessError) as exc:
                logger.warning("盘点后台尚未就绪 (%s)", type(exc).__name__)
            await asyncio.sleep(30)

    async def startup():
        nonlocal monitor
        if mode == "active":
            monitor = asyncio.create_task(maintain_active_engine())
        else:
            schedule_history_restore()

    async def shutdown():
        if monitor:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
        if history_task is not None and not history_task.done():
            history_task.cancel()
            await asyncio.gather(history_task, return_exceptions=True)
        await client.aclose()
        await asyncio.to_thread(engine.close)

    app.add_event_handler("startup", startup)
    app.add_event_handler("shutdown", shutdown)
    return engine
