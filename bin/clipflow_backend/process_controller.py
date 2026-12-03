# -*- coding: utf-8 -*-
from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from upload_event_module.config import (
    DEFAULT_LAN_TEMPLATE_PORTAL_HOST as DEFAULT_HOST,
    DEFAULT_LAN_TEMPLATE_PORTAL_PORT as DEFAULT_PORT,
)
from upload_event_module.logger import log_error, log_info, log_warning
from upload_event_module.services.process_lifetime import (
    register_child_process,
    windows_process_command_line,
)
from upload_event_module.utils import get_data_file_path


def _env_int(name: str, default: int, *, minimum: int, maximum: int) -> int:
    try:
        value = int(str(os.environ.get(name, "") or "").strip() or default)
    except Exception:
        value = int(default)
    return max(int(minimum), min(int(maximum), value))


def _env_flag(name: str, default: bool = False) -> bool:
    raw = str(os.environ.get(name, "") or "").strip().lower()
    if not raw:
        return bool(default)
    return raw in {"1", "true", "yes", "on"}


def _display_host(host: str) -> str:
    text = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
    return "127.0.0.1" if text in {"0.0.0.0", "::"} else text


def _probe_host(host: str) -> str:
    text = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
    return "127.0.0.1" if text in {"0.0.0.0", "::"} else text


def _local_lan_ipv4_addresses() -> list[str]:
    """Return usable LAN IPv4 addresses with the active route first."""
    addresses: list[str] = []
    lan_ranges = (
        ipaddress.ip_network("10.0.0.0/8"),
        ipaddress.ip_network("172.16.0.0/12"),
        ipaddress.ip_network("192.168.0.0/16"),
    )

    def add(value: object) -> None:
        text = str(value or "").strip()
        try:
            parsed = ipaddress.ip_address(text)
        except ValueError:
            return
        if (
            parsed.version != 4
            or parsed.is_loopback
            or parsed.is_link_local
            or not any(parsed in network for network in lan_ranges)
            or text in addresses
        ):
            return
        addresses.append(text)

    # No packet is sent by UDP connect; it only asks Windows which interface
    # would carry normal network traffic and therefore identifies the primary LAN.
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("223.5.5.5", 80))
            add(sock.getsockname()[0])
    except OSError:
        pass
    try:
        for entry in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            add(entry[4][0])
    except OSError:
        pass
    return addresses


class BackendProcessPortalController:
    """Qt-side controller for the standalone FastAPI backend process."""

    _INLINE_IMAGE_COMMAND_FIELDS = {"bytes_b64", "screenshot_bytes_b64"}

    def __init__(
        self,
        *,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        app_token: str = "",
        table_id: str = "",
    ) -> None:
        self.host = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
        self.preferred_port = int(port or DEFAULT_PORT)
        self.app_token = str(app_token or "").strip()
        self.table_id = str(table_id or "").strip()
        # All requests target the local child process. Bypassing the machine's
        # HTTP proxy makes a not-yet-listening health check fail immediately.
        self._local_opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({})
        )
        self.bound_port = self.preferred_port
        self._process: subprocess.Popen | None = None
        self._process_log_file = None
        self._owns_process = False
        self._stop_event = threading.Event()
        self._event_thread: threading.Thread | None = None
        self._snapshot_thread: threading.Thread | None = None
        self._startup_log_thread: threading.Thread | None = None
        self.notice_callback = None
        self.ongoing_callback = None
        self.ongoing_delete_callback = None
        self.maintenance_action_callback = None
        self.shell_event_callback = None
        self._last_snapshot_hash = ""
        self._last_bridge_heartbeat = 0.0
        self._slow_event_count = 0
        self._last_event_duration_ms = 0.0
        self._last_event_kind = ""
        self._last_event_error = ""
        self._slow_event_history: list[dict[str, Any]] = []
        self._event_stream_connected = False
        self._event_stream_connect_count = 0
        self._event_stream_disconnect_count = 0
        self._event_stream_last_connected_at = 0.0
        self._event_stream_last_event_at = 0.0
        self._event_stream_last_error = ""
        self._event_poll_fallback_count = 0
        # Local cache restores the same SQLite snapshot at startup; keep the
        # full backend projection as a periodic repair instead of duplicating it.
        self._last_backend_active_sync_at = time.monotonic()
        self._active_delta_lock = threading.Lock()
        self._active_delta_upserts: list[dict[str, Any]] = []
        self._active_delta_deletes: list[dict[str, Any]] = []
        self._active_delta_thread: threading.Thread | None = None
        self._event_fetch_limit = _env_int(
            "CLIPFLOW_QT_EVENT_FETCH_LIMIT",
            5,
            minimum=1,
            maximum=5,
        )
        self._legacy_portal_callbacks_enabled = _env_flag(
            "CLIPFLOW_ENABLE_QT_LEGACY_PORTAL_CALLBACKS",
            False,
        )
        self._snapshot_interval_s = _env_int(
            "CLIPFLOW_QT_SNAPSHOT_INTERVAL_SECONDS",
            300,
            minimum=30,
            maximum=3600,
        )
        self._startup_timeout_s = _env_int(
            "CLIPFLOW_BACKEND_STARTUP_TIMEOUT_SECONDS",
            75,
            minimum=15,
            maximum=180,
        )
        self._event_stream_timeout_s = _env_int(
            "CLIPFLOW_QT_EVENT_STREAM_TIMEOUT_SECONDS",
            45,
            minimum=15,
            maximum=180,
        )
        self._runtime_root = Path(__file__).resolve().parents[1]
        self._runtime_root_hash = hashlib.sha256(
            os.path.normcase(os.fspath(self._runtime_root)).encode("utf-8")
        ).hexdigest()[:20]
        self._build_version = str(
            os.environ.get("CLIPFLOW_BUILD_VERSION")
            or os.environ.get("CLIPFLOW_PATCH_VERSION")
            or ""
        ).strip()
        if not self._build_version:
            try:
                self._build_version = "source-" + hashlib.sha256(
                    Path(__file__).with_name("main.py").read_bytes()
                ).hexdigest()[:16]
            except OSError:
                self._build_version = "development"

    @classmethod
    def _strip_inline_image_command_fields(cls, value: Any) -> Any:
        if isinstance(value, dict):
            cleaned: dict[str, Any] = {}
            stripped: list[str] = []
            for key, child in value.items():
                if str(key or "") in cls._INLINE_IMAGE_COMMAND_FIELDS:
                    stripped.append(str(key or ""))
                    continue
                cleaned[key] = cls._strip_inline_image_command_fields(child)
            if stripped:
                log_warning(
                    "Qt command payload stripped inline image fields: "
                    + ", ".join(sorted(set(stripped)))
                )
            return cleaned
        if isinstance(value, list):
            return [cls._strip_inline_image_command_fields(item) for item in value]
        return value

    def get_url(self) -> str:
        return f"http://{_display_host(self.host)}:{self.bound_port}"

    def get_lan_urls(self) -> list[str]:
        port = int(self.bound_port or self.preferred_port)
        bind_host = str(self.host or DEFAULT_HOST).strip() or DEFAULT_HOST
        hosts: list[str] = []
        if bind_host in {"0.0.0.0", "::"}:
            hosts.extend(_local_lan_ipv4_addresses())
        elif self._is_specific_bind_host(bind_host) and self._host_is_local_interface(bind_host):
            hosts.append(bind_host)
        return [f"http://{host}:{port}" for host in hosts]

    def get_lan_url(self) -> str:
        urls = self.get_lan_urls()
        return urls[0] if urls else self.get_url()

    def _local_url(self) -> str:
        return f"http://{_probe_host(self.host)}:{self.bound_port}"

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        payload: dict[str, Any] | None = None,
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        url = f"{self._local_url()}{path}"
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        request = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._local_opener.open(request, timeout=timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            raise RuntimeError(self._http_error_message(exc)) from exc
        if not body:
            return {}
        result = json.loads(body.decode("utf-8"))
        return result if isinstance(result, dict) else {}

    def _request_binary_json(
        self,
        method: str,
        path: str,
        *,
        content: bytes,
        content_type: str = "application/octet-stream",
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        url = f"{self._local_url()}{path}"
        headers = {
            "Accept": "application/json",
            "Content-Type": str(content_type or "application/octet-stream"),
        }
        request = urllib.request.Request(
            url,
            data=bytes(content or b""),
            headers=headers,
            method=method,
        )
        try:
            with self._local_opener.open(request, timeout=timeout) as response:
                body = response.read()
        except urllib.error.HTTPError as exc:
            raise RuntimeError(self._http_error_message(exc)) from exc
        if not body:
            return {}
        result = json.loads(body.decode("utf-8"))
        return result if isinstance(result, dict) else {}

    @staticmethod
    def _http_error_message(exc: urllib.error.HTTPError) -> str:
        status = getattr(exc, "code", "") or ""
        reason = getattr(exc, "reason", "") or ""
        detail = ""
        try:
            raw = exc.read()
            if raw:
                text = raw.decode("utf-8", errors="ignore")
                try:
                    body = json.loads(text)
                    if isinstance(body, dict):
                        detail = str(
                            body.get("error")
                            or body.get("message")
                            or body.get("detail")
                            or ""
                        )
                    else:
                        detail = text
                except Exception:
                    detail = text
        except Exception:
            detail = ""
        base = f"HTTP Error {status}: {reason}".strip()
        return f"{base}，响应={detail}" if detail else base

    def _health_payload(self) -> dict[str, Any] | None:
        try:
            result = self._request_json("GET", "/api/health?probe=1", timeout=1.2)
            if not bool(result.get("ok")):
                return None
            data = result.get("data") if isinstance(result.get("data"), dict) else {}
            if not (
                result.get("runtime_root_hash")
                or data.get("runtime_root_hash")
            ) or not (result.get("build_version") or data.get("build_version")):
                detailed = self._request_json("GET", "/api/health", timeout=1.2)
                if bool(detailed.get("ok")):
                    return detailed
            return result
        except Exception:
            return None

    @staticmethod
    def _is_clipflow_backend(payload: dict[str, Any] | None) -> bool:
        if not isinstance(payload, dict):
            return False
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        return (
            str(payload.get("service") or data.get("service") or "").strip()
            == "clipflow_backend"
        )

    def _health_matches_runtime(self, payload: dict[str, Any] | None) -> bool:
        if not isinstance(payload, dict):
            return False
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        service = str(payload.get("service") or data.get("service") or "").strip()
        runtime_hash = str(
            payload.get("runtime_root_hash") or data.get("runtime_root_hash") or ""
        ).strip()
        build_version = str(
            payload.get("build_version") or data.get("build_version") or ""
        ).strip()
        return (
            service == "clipflow_backend"
            and bool(runtime_hash)
            and runtime_hash == self._runtime_root_hash
            and bool(build_version)
            and build_version == self._build_version
        )

    def _health_ok(self) -> bool:
        return self._health_matches_runtime(self._health_payload())

    @staticmethod
    def _backend_log_path() -> Path:
        return Path(get_data_file_path("backend_process.log"))

    def _open_backend_log_file(self):
        self._close_backend_log_file()
        path = self._backend_log_path()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._process_log_file = open(path, "a", encoding="utf-8", errors="ignore")
            self._process_log_file.write(
                "\n"
                + "=" * 72
                + f"\n[{time.strftime('%Y-%m-%d %H:%M:%S')}] start backend process\n"
            )
            self._process_log_file.flush()
            return self._process_log_file
        except Exception as exc:
            log_warning(f"后端进程日志文件打开失败: {exc}")
            self._process_log_file = None
            return subprocess.DEVNULL

    def _close_backend_log_file(self) -> None:
        handle = self._process_log_file
        self._process_log_file = None
        if handle is None:
            return
        try:
            handle.flush()
        except Exception:
            pass
        try:
            handle.close()
        except Exception:
            pass

    @classmethod
    def _backend_log_tail(cls, *, max_chars: int = 2400) -> str:
        path = cls._backend_log_path()
        try:
            if not path.exists():
                return ""
            data = path.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            return ""
        return data[-max(200, int(max_chars or 0)):].strip()

    @staticmethod
    def _port_is_available(host: str, port: int) -> tuple[bool, str]:
        bind_host = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.bind((bind_host, int(port)))
                return True, ""
        except OSError as exc:
            return False, str(exc)
        except Exception as exc:
            return False, str(exc)

    @staticmethod
    def _host_is_local_interface(host: str) -> bool:
        bind_host = str(host or DEFAULT_HOST).strip() or DEFAULT_HOST
        if bind_host in {"0.0.0.0", "::", "127.0.0.1", "localhost"}:
            return True
        family = socket.AF_INET6 if ":" in bind_host else socket.AF_INET
        try:
            with socket.socket(family, socket.SOCK_STREAM) as sock:
                sock.bind((bind_host, 0))
            return True
        except OSError:
            return False

    @staticmethod
    def _port_owner_pid(port: int) -> int:
        if os.name != "nt":
            return 0
        try:
            result = subprocess.run(
                ["netstat", "-ano", "-p", "TCP"],
                capture_output=True,
                text=True,
                errors="ignore",
                timeout=3,
                check=False,
            )
        except Exception:
            return 0
        for raw_line in str(result.stdout or "").splitlines():
            parts = raw_line.split()
            if len(parts) < 5 or parts[0].upper() != "TCP":
                continue
            local_address = str(parts[1] or "")
            local_port = local_address.rsplit(":", 1)[-1].strip()
            state = str(parts[-2] or "").upper()
            pid = str(parts[-1] or "").strip()
            if local_port == str(int(port)) and "LISTEN" in state and pid.isdigit():
                return int(pid)
        return 0

    @classmethod
    def _port_owner_summary(cls, port: int) -> str:
        owner_pid = cls._port_owner_pid(port)
        if not owner_pid:
            return ""
        process_name = ""
        try:
            task = subprocess.run(
                ["tasklist", "/FI", f"PID eq {owner_pid}", "/FO", "CSV", "/NH"],
                capture_output=True,
                text=True,
                errors="ignore",
                timeout=3,
                check=False,
            )
            first_line = next(
                (
                    line.strip()
                    for line in str(task.stdout or "").splitlines()
                    if line.strip() and not line.lstrip().startswith("INFO:")
                ),
                "",
            )
            if first_line.startswith('"'):
                process_name = first_line.split('","', 1)[0].strip('"')
        except Exception:
            process_name = ""
        return (
            f"PID={owner_pid}，进程={process_name}"
            if process_name
            else f"PID={owner_pid}"
        )

    def _force_stop_verified_backend(self) -> bool:
        if os.name != "nt":
            return False
        pid = self._port_owner_pid(self.preferred_port)
        if pid <= 0:
            return False
        try:
            import win32api
            import win32con

            process = win32api.OpenProcess(
                win32con.PROCESS_TERMINATE | win32con.SYNCHRONIZE,
                False,
                pid,
            )
            try:
                command_line = windows_process_command_line(pid).lower()
                if "clipflow_backend.main" not in command_line:
                    return False
                win32api.TerminateProcess(process, 0)
            finally:
                process.Close()
        except Exception as exc:
            log_warning(f"强制结束旧后端失败: {exc}")
            return False
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if self._health_payload() is None:
                log_warning(f"已结束无响应的旧 ClipFlow 后端: PID={pid}")
                return True
            time.sleep(0.1)
        return False

    @staticmethod
    def _is_specific_bind_host(host: str) -> bool:
        text = str(host or "").strip()
        return bool(text and text not in {"0.0.0.0", "::", "127.0.0.1", "localhost"})

    def _candidate_ports(self) -> list[int]:
        return [max(1, int(self.preferred_port or DEFAULT_PORT))]

    def _shutdown_existing_backend(self) -> bool:
        try:
            self._request_json("POST", "/api/backend/shutdown", timeout=2.0)
        except Exception as exc:
            log_warning(f"关闭旧后端失败: {exc}")
            return False
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if self._health_payload() is None:
                return True
            time.sleep(0.25)
        log_warning("旧后端关闭超时。")
        return self._force_stop_verified_backend()

    def get_qt_shell_bootstrap(self) -> dict[str, Any]:
        result = self._request_json("GET", "/api/qt/shell/bootstrap", timeout=10.0)
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "读取 Qt 壳 bootstrap 失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def _wait_for_health(self, timeout_s: float = 30.0) -> bool:
        deadline = time.monotonic() + max(1.0, float(timeout_s or 0))
        while time.monotonic() < deadline:
            if self._health_ok():
                return True
            if self._process is not None and self._process.poll() is not None:
                return False
            time.sleep(0.25)
        return False

    def _build_backend_command(self) -> tuple[list[str], dict[str, str], str]:
        bin_dir = Path(__file__).resolve().parents[1]
        python_exe = self._python_executable(bin_dir)
        env = os.environ.copy()
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = os.pathsep.join(
            [os.fspath(bin_dir), existing] if existing else [os.fspath(bin_dir)]
        )
        # The desktop app is the trusted operator entrypoint. Directly running the
        # backend from a shell still requires an explicit confirmation env var.
        env.setdefault("CLIPFLOW_REQUIRE_REAL_EXTERNAL_CONFIRM", "1")
        env.setdefault("CLIPFLOW_REAL_EXTERNAL_CONFIRMED", "1")
        args = [
            os.fspath(python_exe),
            "-m",
            "clipflow_backend.main",
            "--host",
            self.host,
            "--port",
            str(self.preferred_port),
            "--parent-pid",
            str(os.getpid()),
        ]
        return args, env, os.fspath(bin_dir)

    @staticmethod
    def _python_executable(bin_dir: Path) -> Path:
        override = os.environ.get("CLIPFLOW_BACKEND_PYTHON", "").strip()
        if override:
            candidate = Path(override)
            if candidate.exists():
                return candidate
        candidates = [
            bin_dir / ".venv" / "Scripts" / "python.exe",
            bin_dir / ".venv" / "bin" / "python",
            bin_dir.parent / ".venv" / "Scripts" / "python.exe",
            bin_dir.parent / ".venv" / "bin" / "python",
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
        return Path(sys.executable)

    def start(self) -> str:
        self.bound_port = self.preferred_port
        configured_host = self.host
        if (
            self._is_specific_bind_host(configured_host)
            and not self._host_is_local_interface(configured_host)
        ):
            log_warning(
                f"配置的局域网监听 IP {configured_host} 不属于本机，"
                f"已改用 {DEFAULT_HOST} 监听。签名链接仍按签名链接局域网地址生成。"
            )
            self.host = DEFAULT_HOST
        port_available, _ = self._port_is_available(
            self.host, self.preferred_port
        )
        existing_health = None if port_available else self._health_payload()
        if existing_health and not self._health_matches_runtime(existing_health):
            if self._is_clipflow_backend(existing_health):
                if self._shutdown_existing_backend():
                    existing_health = None
                    time.sleep(0.2)
                else:
                    raise RuntimeError(
                        f"固定端口 {self.preferred_port} 上的旧版后端无法安全关闭。"
                        "请结束旧程序后重新启动。"
                    )
        if existing_health and not self._health_matches_runtime(existing_health):
            data = (
                existing_health.get("data")
                if isinstance(existing_health.get("data"), dict)
                else {}
            )
            existing_pid = existing_health.get("pid") or data.get("pid") or "未知"
            owner = self._port_owner_summary(self.preferred_port)
            owner_text = owner or f"PID={existing_pid}"
            raise RuntimeError(
                f"固定端口 {self.preferred_port} 已被其他或旧版后端占用"
                f"（{owner_text}）。请关闭旧实例后重试。"
            )
        if existing_health:
            if self._shutdown_existing_backend():
                time.sleep(0.2)
            else:
                raise RuntimeError(
                    f"固定端口 {self.preferred_port} 上的旧后端无法安全关闭，"
                    "请关闭旧实例后重试。"
                )
        args, env, cwd = self._build_backend_command()
        startupinfo = None
        creationflags = 0
        if os.name == "nt":
            startupinfo = subprocess.STARTUPINFO()
            startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
            startupinfo.wShowWindow = 0  # SW_HIDE
            creationflags = (
                getattr(subprocess, "CREATE_NO_WINDOW", 0)
                | getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0)
            )
        errors: list[str] = []
        original_host = self.host
        host_candidates = [original_host]
        if self._is_specific_bind_host(original_host):
            host_candidates.append(DEFAULT_HOST)
        for bind_host in host_candidates:
            self.host = str(bind_host or DEFAULT_HOST).strip() or DEFAULT_HOST
            if bind_host != original_host:
                log_warning(
                    f"配置的局域网监听 IP {original_host} 不可用，"
                    f"已改用 {self.host} 监听。签名链接仍按签名链接局域网地址生成。"
                )
            for port in self._candidate_ports():
                self.bound_port = int(port)
                available, bind_error = self._port_is_available(
                    self.host, self.bound_port
                )
                if not available and self._health_ok():
                    if not self._shutdown_existing_backend():
                        errors.append(
                            f"固定端口 {self.bound_port} 上的并发后端无法安全关闭"
                        )
                        continue
                    time.sleep(0.2)
                    available, bind_error = self._port_is_available(
                        self.host, self.bound_port
                    )
                if not available:
                    owner = self._port_owner_summary(self.bound_port)
                    message = (
                        f"监听 {self.host}:{self.bound_port} 不可用"
                        + (f"({bind_error})" if bind_error else "")
                        + (f"，{owner}" if owner else "")
                        + "。固定端口不允许自动切换，请关闭占用该端口的旧实例。"
                    )
                    errors.append(message)
                    log_warning(message)
                    continue
                launch_args = list(args)
                launch_args[launch_args.index("--host") + 1] = self.host
                launch_args[launch_args.index("--port") + 1] = str(self.bound_port)
                log_handle = self._open_backend_log_file()
                try:
                    log_offset = self._backend_log_path().stat().st_size if self._process_log_file else 0
                except OSError:
                    log_offset = 0
                self._process = subprocess.Popen(
                    launch_args,
                    cwd=cwd,
                    env=env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_handle,
                    stderr=log_handle,
                    startupinfo=startupinfo,
                    creationflags=creationflags,
                )
                if not register_child_process(self._process.pid):
                    log_warning(
                        "后端进程未加入 Windows 生命周期 Job，"
                        "将使用父进程监视兜底。"
                    )
                self._owns_process = True
                self._stop_event.clear()
                self._start_startup_log_relay(log_offset)
                if self._wait_for_health(timeout_s=float(self._startup_timeout_s)):
                    self._ensure_bridge_threads()
                    log_info(f"局域网后端子进程已启动: {self.get_url()}")
                    return self.get_url()
                code = self._process.poll() if self._process else None
                tail = self._backend_log_tail()
                errors.append(
                    f"监听 {self.host}:{self.bound_port} 启动失败，退出码={code}"
                    + (f"，日志尾部={tail}" if tail else "")
                )
                process = self._process
                if process is not None and process.poll() is None:
                    try:
                        process.terminate()
                        process.wait(timeout=2)
                    except Exception:
                        try:
                            process.kill()
                        except Exception:
                            pass
                self._process = None
                self._owns_process = False
                self._stop_event.set()
                if self._startup_log_thread:
                    self._startup_log_thread.join(timeout=1)
                    self._startup_log_thread = None
                self._close_backend_log_file()
        self.host = original_host
        self.stop()
        detail = "；".join(errors[-3:]) if errors else "未找到可用端口"
        log_path = self._backend_log_path()
        raise RuntimeError(f"局域网后端进程启动失败: {detail}。日志={log_path}")

    def stop(self) -> None:
        self._stop_event.set()
        self._flush_active_delta_once(timeout=3.0)
        if self._owns_process:
            try:
                self._request_json("POST", "/api/backend/shutdown", payload={}, timeout=1.5)
            except Exception:
                pass
        for attr in ("_event_thread", "_snapshot_thread", "_active_delta_thread", "_startup_log_thread"):
            thread = getattr(self, attr, None)
            if thread and thread.is_alive():
                try:
                    thread.join(timeout=2)
                except Exception:
                    pass
            if not thread or not thread.is_alive():
                setattr(self, attr, None)
        process = self._process
        if process is not None and process.poll() is None:
            try:
                process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
        self._process = None
        self._owns_process = False
        self._close_backend_log_file()

    def _start_startup_log_relay(self, offset: int) -> None:
        if self._startup_log_thread and self._startup_log_thread.is_alive():
            return
        if not self._process_log_file or not self._process:
            return
        from lan_bitable_template_portal.lighthouse_startup_log import relay_file
        self._startup_log_thread = threading.Thread(
            target=relay_file,
            args=(self._backend_log_path(), offset, self._stop_event, self._process.pid),
            name="ClipFlowOpenClawStartupLog", daemon=True,
        )
        try:
            self._startup_log_thread.start()
        except (OSError, RuntimeError):
            self._startup_log_thread = None
            log_warning('OpenClaw 控制台日志转发未启动，详情仍保留在后端日志文件。')

    def _ensure_bridge_threads(self) -> None:
        if self._event_thread is None or not self._event_thread.is_alive():
            self._event_thread = threading.Thread(
                target=self._event_loop,
                name="ClipFlowBackendQtEventBridge",
                daemon=True,
            )
            self._event_thread.start()
        if self._snapshot_thread is None or not self._snapshot_thread.is_alive():
            self._snapshot_thread = threading.Thread(
                target=self._snapshot_loop,
                name="ClipFlowBackendSnapshotBridge",
                daemon=True,
            )
            self._snapshot_thread.start()

    def _sync_backend_active_items_once(self, *, force: bool = False) -> None:
        callback = self.shell_event_callback
        if callback is None:
            return
        now = time.monotonic()
        interval = max(15.0, min(float(self._snapshot_interval_s or 300), 600.0))
        if not force and now - float(self._last_backend_active_sync_at or 0.0) < interval:
            return
        self._last_backend_active_sync_at = now
        try:
            payload = self.get_qt_shell_bootstrap()
        except Exception as exc:
            log_warning(f"Qt 后端活动条目补齐失败: {exc}")
            return
        items = payload.get("active_items") if isinstance(payload, dict) else []
        if not isinstance(items, list):
            return
        for row in items[:500]:
            if not isinstance(row, dict):
                continue
            try:
                accepted = callback(
                    "active_upsert",
                    {"item": row, "source": "backend_active_sync"},
                )
                if isinstance(accepted, dict) and not accepted.get("ok", True):
                    log_warning(
                        "Qt 后端活动条目补齐被拒绝: "
                        f"{accepted.get('error') or accepted}"
                    )
            except Exception as exc:
                log_warning(f"Qt 后端活动条目补齐执行失败: {exc}")
                break

    def _event_loop(self) -> None:
        delay = 0.25
        next_sse_attempt = 0.0
        while not self._stop_event.wait(delay):
            if (
                self.maintenance_action_callback is None
                and self.ongoing_delete_callback is None
                and self.notice_callback is None
                and self.shell_event_callback is None
            ):
                delay = 1.0
                continue
            self._sync_backend_active_items_once()
            now = time.monotonic()
            if now >= next_sse_attempt:
                if self._event_stream_once():
                    delay = 0.25
                    continue
                next_sse_attempt = time.monotonic() + 5.0
            try:
                self._event_poll_fallback_count += 1
                result = self._request_json(
                    "GET",
                    f"/api/qt/events?limit={self._event_fetch_limit}",
                    timeout=3.0,
                )
                items = ((result.get("data") or {}).get("items") or []) if result.get("ok") else []
            except Exception:
                delay = 5.0
                continue
            for item in items:
                self._dispatch_event(item)
            delay = 0.5 if items else 2.5

    def _event_stream_once(self) -> bool:
        url = f"{self._local_url()}/api/qt/events/stream"
        request = urllib.request.Request(
            url,
            headers={"Accept": "text/event-stream"},
            method="GET",
        )
        lines: list[str] = []
        try:
            with self._local_opener.open(
                request,
                timeout=float(self._event_stream_timeout_s),
            ) as response:
                self._event_stream_connected = True
                self._event_stream_connect_count += 1
                self._event_stream_last_connected_at = time.time()
                self._event_stream_last_error = ""
                while not self._stop_event.is_set():
                    raw_line = response.readline()
                    if not raw_line:
                        return False
                    line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if line:
                        lines.append(line)
                        continue
                    self._handle_sse_event(lines)
                    lines = []
            return True
        except Exception as exc:
            self._event_stream_last_error = str(exc)
            return False
        finally:
            if self._event_stream_connected:
                self._event_stream_disconnect_count += 1
            self._event_stream_connected = False

    def _handle_sse_event(self, lines: list[str]) -> None:
        if not lines:
            return
        event_name = "message"
        data_lines: list[str] = []
        for line in lines:
            if line.startswith(":"):
                continue
            if line.startswith("event:"):
                event_name = line.split(":", 1)[1].strip() or "message"
                continue
            if line.startswith("data:"):
                data_lines.append(line.split(":", 1)[1].lstrip())
        if event_name != "qt_event" or not data_lines:
            return
        try:
            item = json.loads("\n".join(data_lines))
        except Exception:
            return
        if isinstance(item, dict):
            self._event_stream_last_event_at = time.time()
            self._dispatch_event(item)

    def _dispatch_event(self, item: dict[str, Any]) -> None:
        event_id = int((item or {}).get("id") or 0)
        payload = (item or {}).get("payload") if isinstance(item, dict) else {}
        payload = payload if isinstance(payload, dict) else {}
        kind = str(payload.get("kind") or "").strip()
        ok = False
        error = ""
        started = time.perf_counter()
        try:
            if kind == "maintenance_action":
                if not self._legacy_portal_callbacks_enabled:
                    log_warning("已忽略旧门户 maintenance_action 事件；通告业务应由后端执行。")
                    ok = True
                else:
                    callback_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
                    callback = self.maintenance_action_callback
                    if callback is None:
                        raise RuntimeError("Qt 通告动作回调未连接。")
                    accepted = callback(callback_payload)
                    ok = bool(accepted.get("ok")) if isinstance(accepted, dict) else bool(accepted)
                    error = str(accepted.get("error") or "") if isinstance(accepted, dict) else ""
            elif kind == "ongoing_delete":
                if not self._legacy_portal_callbacks_enabled:
                    log_warning("已忽略旧门户 ongoing_delete 事件；删除业务应由后端执行。")
                    ok = True
                else:
                    callback_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
                    callback = self.ongoing_delete_callback
                    if callback is None:
                        raise RuntimeError("Qt 删除回调未连接。")
                    accepted = callback(callback_payload)
                    ok = bool(accepted.get("ok")) if isinstance(accepted, dict) else bool(accepted)
                    error = str(accepted.get("error") or "") if isinstance(accepted, dict) else ""
            elif kind == "notice":
                callback_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
                callback = self.notice_callback
                if callback is None:
                    raise RuntimeError("Qt 通告回填回调未连接。")
                accepted = callback(callback_payload)
                ok = bool(accepted.get("ok")) if isinstance(accepted, dict) else bool(accepted)
                error = str(accepted.get("error") or "") if isinstance(accepted, dict) else ""
            elif kind in {
                "clipboard_candidate",
                "dialog_request",
                "active_upsert",
                "active_delete",
                "history_append",
                "status_banner",
                "clipboard_status",
            }:
                callback_payload = payload.get("payload") if isinstance(payload.get("payload"), dict) else {}
                callback = self.shell_event_callback
                if callback is None:
                    raise RuntimeError(f"Qt shell 事件回调未连接: {kind}")
                accepted = callback(kind, callback_payload)
                ok = bool(accepted.get("ok")) if isinstance(accepted, dict) else bool(accepted)
                error = str(accepted.get("error") or "") if isinstance(accepted, dict) else ""
            else:
                ok = True
        except Exception as exc:
            ok = False
            error = str(exc)
            log_warning(f"Qt 后端事件执行失败: event_id={event_id}, error={exc}")
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            self._last_event_duration_ms = round(elapsed_ms, 1)
            self._last_event_kind = kind
            self._last_event_error = error
            if elapsed_ms >= 500.0:
                self._slow_event_count += 1
                self._slow_event_history.append(
                    {
                        "event_id": event_id,
                        "kind": kind,
                        "elapsed_ms": round(elapsed_ms, 1),
                        "error": error,
                        "at": time.time(),
                    }
                )
                self._slow_event_history = self._slow_event_history[-10:]
                log_error(
                    "Qt后端事件执行耗时过长: "
                    f"event_id={event_id}, kind={kind or '-'}, elapsed_ms={elapsed_ms:.1f}"
                )
        if event_id:
            self._ack_event(event_id, ok=ok, error=error)

    def _ack_event(self, event_id: int, *, ok: bool, error: str = "") -> None:
        event_id = int(event_id or 0)
        if not event_id:
            return
        payload = {"ok": bool(ok), "error": str(error or "")}
        last_error = ""
        for attempt in range(1, 4):
            try:
                self._request_json(
                    "POST",
                    f"/api/qt/events/{event_id}/ack",
                    payload=payload,
                    timeout=3.0,
                )
                return
            except Exception as exc:
                last_error = str(exc)
                if attempt < 3:
                    time.sleep(0.25 * attempt)
        log_warning(f"Qt 后端事件确认失败: event_id={event_id}, error={last_error}")

    def _post_bridge_heartbeat(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - float(self._last_bridge_heartbeat or 0) < 10.0:
            return
        self._last_bridge_heartbeat = now
        try:
            self._request_json(
                "POST",
                "/api/qt/bridge-heartbeat",
                payload={
                    "notice_callback": self.notice_callback is not None,
                    "ongoing_callback": self.ongoing_callback is not None,
                    "ongoing_delete_callback": self.ongoing_delete_callback is not None,
                    "maintenance_action_callback": self.maintenance_action_callback is not None,
                    "shell_event_callback": self.shell_event_callback is not None,
                    "event_thread_alive": bool(
                        self._event_thread and self._event_thread.is_alive()
                    ),
                    "snapshot_thread_alive": bool(
                        self._snapshot_thread and self._snapshot_thread.is_alive()
                    ),
                    "owns_process": bool(self._owns_process),
                    "pid": int(self._process.pid) if self._process and self._process.pid else 0,
                    "slow_event_count": int(self._slow_event_count),
                    "last_event_duration_ms": float(self._last_event_duration_ms or 0),
                    "last_event_kind": self._last_event_kind,
                    "last_event_error": self._last_event_error,
                    "slow_event_history": list(self._slow_event_history),
                    "event_stream": {
                        "connected": bool(self._event_stream_connected),
                        "connect_count": int(self._event_stream_connect_count),
                        "disconnect_count": int(self._event_stream_disconnect_count),
                        "last_connected_at": float(
                            self._event_stream_last_connected_at or 0
                        ),
                        "last_event_at": float(self._event_stream_last_event_at or 0),
                        "last_error": self._event_stream_last_error,
                        "poll_fallback_count": int(self._event_poll_fallback_count),
                    },
                },
                timeout=2.0,
            )
        except Exception:
            return

    @staticmethod
    def _snapshot_digest(items: list[dict[str, Any]]) -> str:
        digest = hashlib.sha1()
        digest.update(str(len(items or [])).encode("utf-8"))
        digest.update(b"\0")
        fields = (
            "active_item_id",
            "record_id",
            "notice_type",
            "status",
            "text",
            "building",
            "building_codes",
            "start_time",
            "end_time",
            "time",
            "source_record_id",
            "source_only",
            "maintenance_cycle",
            "lan_created_from_portal",
        )
        for item in items or []:
            if not isinstance(item, dict):
                continue
            for field in fields:
                value = item.get(field)
                if isinstance(value, (list, tuple, set)):
                    value = ",".join(str(part) for part in value)
                digest.update(str(value or "").encode("utf-8", errors="ignore"))
                digest.update(b"\0")
        return digest.hexdigest()

    def _snapshot_loop(self) -> None:
        while not self._stop_event.wait(float(self._snapshot_interval_s or 8)):
            self._post_bridge_heartbeat()
            callback = self.ongoing_callback
            if callback is None:
                continue
            try:
                items = callback("ALL")
                if not isinstance(items, list):
                    items = []
                digest = self._snapshot_digest(items)
                if digest == self._last_snapshot_hash:
                    continue
                self._last_snapshot_hash = digest
                self._request_json(
                    "POST",
                    "/api/qt/ongoing-snapshot",
                    payload={"items": items},
                    timeout=5.0,
                )
            except Exception as exc:
                log_warning(f"Qt 进行中快照上报失败: {exc}")

    def set_notice_callback(self, callback) -> None:
        self.notice_callback = callback

    def set_ongoing_callback(self, callback) -> None:
        self.ongoing_callback = callback
        self._ensure_bridge_threads()

    def set_ongoing_delete_callback(self, callback) -> None:
        self.ongoing_delete_callback = (
            callback if self._legacy_portal_callbacks_enabled else None
        )
        self._ensure_bridge_threads()

    def set_maintenance_action_callback(self, callback) -> None:
        self.maintenance_action_callback = (
            callback if self._legacy_portal_callbacks_enabled else None
        )
        self._ensure_bridge_threads()

    def set_shell_event_callback(self, callback, *, initial_sync: bool = True) -> None:
        self.shell_event_callback = callback
        self._ensure_bridge_threads()
        if not initial_sync:
            return
        try:
            threading.Thread(
                target=lambda: self._sync_backend_active_items_once(force=True),
                name="ClipFlowBackendActiveInitialSync",
                daemon=True,
            ).start()
        except Exception:
            pass

    def mark_job_upload_result(self, job_id: str, **kwargs) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        try:
            self._request_json(
                "POST",
                f"/api/qt/jobs/{urllib.parse.quote(job_id)}/result",
                payload=dict(kwargs or {}),
                timeout=5.0,
            )
        except Exception as exc:
            log_warning(f"后端任务结果回写失败: job_id={job_id}, error={exc}")

    def mark_job_progress(self, job_id: str, **patch) -> None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return
        try:
            self._request_json(
                "POST",
                f"/api/qt/jobs/{urllib.parse.quote(job_id)}/progress",
                payload=dict(patch or {}),
                timeout=5.0,
            )
        except Exception as exc:
            log_warning(f"后端任务进度回写失败: job_id={job_id}, error={exc}")

    def get_job(self, job_id: str) -> dict | None:
        job_id = str(job_id or "").strip()
        if not job_id:
            return None
        try:
            result = self._request_json(
                "GET",
                f"/api/qt/jobs/{urllib.parse.quote(job_id)}",
                timeout=3.0,
            )
            if result.get("ok") and isinstance(result.get("data"), dict):
                return result.get("data")
        except Exception:
            return None
        return None

    def execute_qt_notice_upload(self, payload: dict[str, Any]) -> dict:
        payload = dict(payload or {})
        action_type = str(payload.get("action_type") or "").strip()
        operation_id = str(payload.get("operation_id") or "").strip()
        command = {
            "upload": "notice_upload",
            "update": "notice_update",
            "end": "notice_end",
            "upload_replace": "notice_archive",
        }.get(action_type, "notice_upload")
        try:
            return self.submit_qt_command(
                command,
                payload,
                timeout=float(
                    _env_int(
                        "CLIPFLOW_QT_NOTICE_UPLOAD_TIMEOUT_SECONDS",
                        240,
                        minimum=120,
                        maximum=900,
                    )
                ),
            )
        except Exception as exc:
            recovered = self._recover_qt_notice_upload_result(
                payload,
                action_type=action_type,
                operation_id=operation_id,
            )
            if recovered is not None:
                return recovered
            raise RuntimeError(f"本机后端执行 Qt 上传失败: {exc}") from exc

    def get_qt_notice_operation(self, operation_id: str) -> dict | None:
        operation_id = str(operation_id or "").strip()
        if not operation_id:
            return None
        try:
            result = self._request_json(
                "GET",
                "/api/qt/notice-operations/"
                + urllib.parse.quote(operation_id, safe=""),
                timeout=5.0,
            )
        except Exception:
            return None
        data = result.get("data") if bool(result.get("ok")) else None
        return data if isinstance(data, dict) else None

    def _recover_qt_notice_upload_result(
        self,
        payload: dict[str, Any],
        *,
        action_type: str,
        operation_id: str,
    ) -> dict | None:
        if not operation_id:
            return None
        data_dict = payload.get("data_dict")
        data_dict = data_dict if isinstance(data_dict, dict) else {}
        event_notice = str(data_dict.get("notice_type") or "") == "事件通告"
        operation = None
        for delay in (0.0, 0.5, 1.0, 2.0, 4.0, 8.0):
            if delay:
                time.sleep(delay)
            operation = self.get_qt_notice_operation(operation_id)
            if event_notice:
                from upload_event_module.event_delivery_receipt import qt_event_delivery_reply

                reply = qt_event_delivery_reply(operation, operation_id, data_dict.get("record_id") or "")
                if reply is not None:
                    return reply
            status = str((operation or {}).get("status") or "").strip()
            operation_result = dict((operation or {}).get("result") or {})
            if status in {"completed", "failed"} or (
                status == "remote_written"
                and bool(operation_result.get("local_projection_completed"))
                and (
                    not event_notice
                    or bool(
                        operation_result.get("operation_settled")
                        or operation_result.get("robot_sent")
                        or operation_result.get("robot_skipped")
                        or operation_result.get("last_robot_error")
                    )
                )
            ):
                break
        if not isinstance(operation, dict):
            return None
        status = str(operation.get("status") or "").strip()
        if status not in {"completed", "remote_written", "failed"}:
            return None
        original_record_id = str(data_dict.get("record_id") or "").strip()
        target_record_id = str(
            operation.get("target_record_id")
            or (operation.get("result") or {}).get("record_id")
            or data_dict.get("target_record_id")
            or original_record_id
        ).strip()
        action_name = {
            "upload": "上传",
            "update": "更新",
            "end": "结束",
            "upload_replace": "归档",
        }.get(action_type, "上传")
        result_payload = dict(operation.get("result") or {})
        if status == "failed":
            return {
                "ok": False,
                "name": action_name,
                "message": str(operation.get("error") or "上传失败。"),
                "record_id": original_record_id or target_record_id,
                "real_record_id": "",
                "operation_recovered": True,
            }
        if status == "remote_written" and not (
            result_payload.get("local_projection_completed")
            and (
                not event_notice
                or result_payload.get("operation_settled")
                or result_payload.get("robot_sent")
                or result_payload.get("robot_skipped")
                or result_payload.get("last_robot_error")
            )
        ):
            return {
                "ok": False,
                "name": action_name,
                "message": str(
                    operation.get("error")
                    or result_payload.get("verification_error")
                    or "目标多维已写入，本地状态正在核验补偿，请重试。"
                ),
                "record_id": original_record_id or target_record_id,
                "real_record_id": target_record_id,
                "target_record_id": target_record_id,
                "operation_id": operation_id,
                "remote_written": True,
                "operation_recovered": True,
            }
        message = str(result_payload.get("message") or target_record_id).strip()
        response = {
            "ok": True,
            "name": action_name,
            "message": message,
            "record_id": original_record_id or target_record_id,
            "real_record_id": target_record_id,
            "record_version": str(
                operation.get("observed_record_version") or ""
            ),
            "remote_written": True,
            "operation_recovered": True,
        }
        if status == "remote_written":
            response["message_warning"] = (
                "多维写入已完成，后端正在收尾；界面已按成功状态恢复。"
            )
        return response

    def upload_notice_attachment(
        self,
        content: bytes,
        *,
        file_name: str = "notice_image.png",
        mime_type: str = "image/png",
    ) -> dict[str, Any]:
        if not content:
            raise RuntimeError("图片内容为空。")
        quoted_name = urllib.parse.quote(str(file_name or "notice_image.png"))
        result = self._request_binary_json(
            "POST",
            f"/api/qt/local/notice-attachments?file_name={quoted_name}",
            content=bytes(content),
            content_type=str(mime_type or "image/png"),
            timeout=60.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "上传本机图片附件失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def submit_qt_command(
        self,
        command: str,
        payload: dict[str, Any] | None = None,
        *,
        timeout: float = 120.0,
    ) -> dict:
        request_payload = {
            "command": str(command or "").strip(),
            "payload": self._strip_inline_image_command_fields(dict(payload or {})),
        }
        result = self._request_json(
            "POST",
            "/api/qt/commands",
            payload=request_payload,
            timeout=max(1.0, float(timeout or 120.0)),
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "提交 Qt command 失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def submit_qt_dialog_result(self, session_id: str, *, status: str, result_payload: dict[str, Any] | None = None) -> dict:
        request_payload = {
            "session_id": str(session_id or "").strip(),
            "status": str(status or "").strip(),
            "result": dict(result_payload or {}),
        }
        result = self._request_json(
            "POST",
            "/api/qt/dialog-result",
            payload=request_payload,
            timeout=30.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "提交 dialog 结果失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def create_qt_dialog_session(self, payload: dict[str, Any] | None = None) -> dict:
        result = self._request_json(
            "POST",
            "/api/qt/dialog-sessions",
            payload=dict(payload or {}),
            timeout=30.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "创建 dialog session 失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def post_local_clipboard_event(
        self,
        content: str,
        *,
        ts: int | None = None,
        source: str = "clipboard",
        target_record_id: str = "",
        source_record_id: str = "",
        qt_active_item_id: str = "",
        qt_upload_in_progress: bool = False,
    ) -> dict:
        payload = {
            "content": str(content or "").strip(),
            "ts": int(ts or time.time() * 1000),
            "source": str(source or "clipboard"),
            "target_record_id": str(target_record_id or "").strip(),
            "source_record_id": str(source_record_id or "").strip(),
            "qt_active_item_id": str(qt_active_item_id or "").strip(),
            "qt_upload_in_progress": bool(qt_upload_in_progress),
        }
        result = self._request_json(
            "POST",
            "/api/qt/local/clipboard-event",
            payload=payload,
            timeout=10.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "提交剪贴板事件失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def post_local_heartbeat(self, payload: dict[str, Any] | None = None) -> dict:
        result = self._request_json(
            "POST",
            "/api/qt/local/heartbeat",
            payload=dict(payload or {}),
            timeout=5.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "Qt 本机心跳失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def acknowledge_clipboard_candidate(
        self,
        candidate_id: str,
        *,
        ok: bool = True,
        status: str = "",
    ) -> dict:
        candidate_id = str(candidate_id or "").strip()
        if not candidate_id:
            raise RuntimeError("缺少 clipboard candidate_id。")
        result = self._request_json(
            "POST",
            f"/api/qt/clipboard-candidates/{urllib.parse.quote(candidate_id)}/ack",
            payload={"ok": bool(ok), "status": str(status or "")},
            timeout=10.0,
        )
        if not bool(result.get("ok")):
            raise RuntimeError(str(result.get("error") or "确认 clipboard candidate 失败。"))
        data = result.get("data")
        return data if isinstance(data, dict) else {}

    def post_active_items_delta(
        self,
        *,
        upserts: list[dict[str, Any]] | None = None,
        deletes: list[dict[str, Any]] | None = None,
    ) -> None:
        clean_upserts = [item for item in (upserts or []) if isinstance(item, dict)]
        clean_deletes = [item for item in (deletes or []) if isinstance(item, dict)]
        if not clean_upserts and not clean_deletes:
            return
        with self._active_delta_lock:
            self._active_delta_upserts.extend(clean_upserts)
            self._active_delta_deletes.extend(clean_deletes)
            if self._active_delta_thread and self._active_delta_thread.is_alive():
                return
            self._active_delta_thread = threading.Thread(
                target=self._active_delta_loop,
                name="ClipFlowBackendActiveDeltaBridge",
                daemon=True,
            )
            self._active_delta_thread.start()

    def _active_delta_loop(self) -> None:
        while not self._stop_event.is_set():
            time.sleep(0.1)
            with self._active_delta_lock:
                upserts = self._active_delta_upserts
                deletes = self._active_delta_deletes
                self._active_delta_upserts = []
                self._active_delta_deletes = []
            if upserts or deletes:
                self._post_active_delta(upserts, deletes, timeout=3.0)
            with self._active_delta_lock:
                if not self._active_delta_upserts and not self._active_delta_deletes:
                    self._active_delta_thread = None
                    return

    def _post_active_delta(
        self,
        upserts: list[dict[str, Any]],
        deletes: list[dict[str, Any]],
        *,
        timeout: float,
    ) -> None:
        try:
            self._request_json(
                "POST",
                "/api/qt/active-items/delta",
                payload={"upserts": upserts, "deletes": deletes},
                timeout=timeout,
            )
        except Exception as exc:
            log_warning(f"Qt active item 增量上报失败: {exc}")

    def _flush_active_delta_once(self, *, timeout: float = 3.0) -> None:
        with self._active_delta_lock:
            upserts = self._active_delta_upserts
            deletes = self._active_delta_deletes
            self._active_delta_upserts = []
            self._active_delta_deletes = []
        if upserts or deletes:
            self._post_active_delta(upserts, deletes, timeout=timeout)
