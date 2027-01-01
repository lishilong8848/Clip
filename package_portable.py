import argparse

import hashlib
from copy import copy

import json

import os

import re

import shutil

import subprocess

import sys

import tempfile

import time

import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import threading

from pathlib import Path
from functools import lru_cache
import packaging_preflight
from bin.frontend_assets import FRONTEND_INDEX, V2_MANIFEST, is_frontend_asset, referenced_assets
from bin.alarm_scan.bootstrap import SEED_PATH as ALARM_SCAN_SEED_PATH
from bin.lan_bitable_template_portal.stocktake_history_release import SEED_PATH, prepare_release_seed
from bin.upload_event_module.services import release_journal




APP_NAME = "ClipFlow"

PROJECT_ROOT = Path(__file__).resolve().parent

BUILD_DIR = PROJECT_ROOT / "build_output"

BIN_DIR = PROJECT_ROOT / "bin"

WHEELS_DIR = PROJECT_ROOT / "bin" / "wheels"

PATCH_SEQUENCE_STATE_FILE = BUILD_DIR / ".patch_sequence_state.json"

PREFERRED_BUILD_PYTHON = Path(r"D:\Python313\python.exe")

DEFAULT_MAJOR_VERSION = 2  # 默认大版本

BASE_VERSION_ID = f"{APP_NAME}_V{DEFAULT_MAJOR_VERSION}"


LEGACY_PATCH_ZIP_NAME = "ClipFlow_patch_only.zip"

# Recompress larger patches without imposing a distribution size cap.
PATCH_RECOMPRESS_MIN_BYTES = 10_000_000

PREFLIGHT_WORKERS = min(4, os.cpu_count() or 1)

AUTO_UPLOAD_FEISHU = True  # 将完整补丁发布到飞书多维表

# 版本命名模式：

# - "timestamp": ClipFlow_portable_YYYYmmdd_HHMMSS (旧格式)

# - "base_ts":   ClipFlow_M{BASE}_S{YYYYmmdd_HHMMSS} (大版本+小版本)

# - "base_simple": ClipFlow_V1_YYYYmmdd_HHMMSS (大版本+时间戳)

VERSION_NAMING = "base_simple"

DEFAULT_FORCE_UI_UPDATE = True  # 是否强制用户重启程序以更新UI界面

EXCLUDE_FILES = {
    "feishu_app_profile.json",
    "feishu_bootstrap.json",

    "vc_redist.x64.exe",

    "package_portable.py",
    "packaging_preflight.py",

    "分发前检查清单.md",

    "静默启动.bat",

    "active_cache.json",

    "app_log.txt",

    "config.json",

    "history.json",

    "feishu_error_code.md",

    "debug_feishu_fields.py",

    "debug_feishu_fields_json.py",

    "fields_output.json",

    "test_create_record.py",

}



EXCLUDE_TOP_LEVEL = {

    ".git",

    ".idea",

    ".vscode",

    "output",

    "__pycache__",

    "build_output",

    "data",

} | EXCLUDE_FILES



EXCLUDE_DIR_NAMES = {
    ".dws", "dws-runtime-cache",
    "dingtalk_automation",
    ".deepcode",
    ".agents",
    ".codex",
    ".claude",

    ".git",

    ".idea",

    ".vscode",

    ".vite",

    ".pytest_cache",

    "node_modules",

    "public_polling_relay",

    "__pycache__",

}


RUNTIME_DATA_DIR_PARTS = (
    (".runtime",),
    ("bin", "data"),
    ("bin", "runtime"),
    ("bin", "resources", "knowledge_model"),
    ("data",),
)

RUNTIME_DATA_SUFFIXES = {
    ".db",
    ".sqlite",
    ".sqlite3",
    ".db-wal",
    ".db-shm",
    ".sqlite-wal",
    ".sqlite-shm",
    ".sqlite3-wal",
    ".sqlite3-shm",
}

STOCKTAKE_ENGINE_FILES = {
    "engine.cjs", "engine-runtime-win64.zip", "runtime-bundle-proof.json",
    "unpack_runtime.py", "fixture.cjs", "reminder_authority.py", "stocktake_authority.py", "ledger_authority.cjs",
    "closed_history.cjs",
}



FORCE_PATCH_INCLUDE_FILES = {

    # The local baseline can already be updated while clients are still older.
    # Always ship both entries; their complete asset closure is copied below.
    FRONTEND_INDEX,
    FRONTEND_INDEX.with_name("assistant.html"),

    Path("bin") / "upload_event_module" / "web" / "index.html",

    Path("bin") / "upload_event_module" / "services" / "process_lifetime.py",
    Path("启动程序.bat"),
    Path("bin/refactored_main.py"),
    Path("bin/alarm_scan/__init__.py"),
    Path("bin/alarm_scan/configuration.py"),
    Path("bin/alarm_scan/bootstrap.py"),
    Path("bin/alarm_scan/routes.py"),
    Path("bin/alarm_scan/receiver.py"),
    Path("bin/alarm_scan/scan.html"),
    Path("bin/public_access/frpc-distribution.json"),
    Path("bin/public_access/deployment.json"),
    Path("bin/openclaw_service/__main__.py"),
    Path("bin/openclaw_service/launcher.py"),
    Path("bin/openclaw_service/client.py"),
    Path("bin/openclaw_service/protocol.py"),
    Path("bin/openclaw_service/diagnostics.py"),
    Path("bin/openclaw_service/diagnostic_store.py"),
    Path("bin/lan_bitable_template_portal/assistant_diagnostics_cloud.py"),
    Path("bin/upload_event_module/services/feishu_app_migration.py"),
    Path("bin/lan_bitable_template_portal/feishu_identity.py"),
    Path("bin/lan_bitable_template_portal/feishu_identity_migration.py"),
    Path("bin/lan_bitable_template_portal/feishu_identity_documents.py"),
    Path("bin/lan_bitable_template_portal/feishu_identity_manifest.py"),
    Path("bin/lan_bitable_template_portal/feishu_identity_profile.json"),
    Path("bin/lan_bitable_template_portal/personnel_signature_ids.json"),
    Path("bin/lan_bitable_template_portal/personnel_source.py"),
    Path("bin/openclaw_service/update.py"),
    Path("bin/openclaw_service/assistant/lighthouse_extensions.py"),
    Path("bin/openclaw_service/assistant/lighthouse_mcp_builtin.py"),
    Path("bin/openclaw_service/assistant/lighthouse_mcp_office.py"),
    Path("bin/openclaw_service/assistant/lighthouse_mcp_public.py"),
    Path("bin/openclaw_service/assistant/lighthouse_document_tools.py"),
    Path("bin/openclaw_service/assistant/lighthouse_office_tools.py"),
    Path("bin/openclaw_service/assistant/lighthouse_diagrams.py"),
    Path("bin/resources/assistant_tools/mermaid.min.js"),
    Path("bin/resources/assistant_tools/MERMAID-LICENSE.txt"),
    Path("bin/lan_bitable_template_portal/lighthouse_routes.py"),
    Path("bin/lan_bitable_template_portal/lighthouse_icon_weather.py"),
    Path("bin/lan_bitable_template_portal/workbench_calendar.py"),
    Path("bin/lan_bitable_template_portal/work_item_notes.py"),
    Path("bin/lan_bitable_template_portal/notice_memory_titles.py"),
    Path("bin/lan_bitable_template_portal/pre_shift_photo.py"),
    Path("bin/lan_bitable_template_portal/pre_shift_location.py"),
    Path("bin/lan_bitable_template_portal/pre_shift_location_distribution.py"),
    Path("bin/lan_bitable_template_portal/lighthouse_bridge.py"),
    Path("bin/lan_bitable_template_portal/assistant_shared_read.py"),
    Path("bin/lan_bitable_template_portal/assistant_monthly.py"),
    Path("bin/lan_bitable_template_portal/assistant_monthly_tables.py"),
    Path("bin/lan_bitable_template_portal/assistant_evidence.py"),
    Path("bin/openclaw_service/assistant/lighthouse_project.py"),
    Path("bin/openclaw_service/assistant/lighthouse_dialog.py"),
    Path("bin/openclaw_service/assistant/lighthouse_analytics.py"),
    Path("bin/lan_bitable_template_portal/assistant_operations.py"),
    Path("bin/lan_bitable_template_portal/assistant_relations.py"),
    Path("bin/lan_bitable_template_portal/assistant_graph.py"),
    Path("bin/lan_bitable_template_portal/assistant_crosscheck.py"),
    Path("bin/openclaw_service/assistant/lighthouse_investigate.py"),
    Path("bin/openclaw_service/assistant/lighthouse_chart.py"),
    Path("bin/openclaw_service/assistant/lighthouse_insights.py"),
    Path("bin/openclaw_service/assistant/lighthouse_periods.py"),
    Path("bin/openclaw_service/assistant/lighthouse_monthly.py"),
    Path("bin/openclaw_service/assistant/lighthouse_event_specialty.py"),
    Path("bin/openclaw_service/assistant/lighthouse_statistics.py"),
    Path("bin/openclaw_service/assistant/openclaw/runtime.json"),
    Path("bin/openclaw_service/assistant/openclaw/native-paths.mjs"),
    Path("bin/openclaw_service/assistant/openclaw/gateway-start.mjs"),
    Path("bin/openclaw_service/assistant/openclaw/distribution.json"),
    Path("bin/openclaw_service/assistant/openclaw/knowledge-model.json"),
    Path("bin/openclaw_service/assistant/openclaw/plugin/index.mjs"),
    Path("bin/openclaw_service/assistant/openclaw/plugin/package.json"),
    Path("bin/openclaw_service/assistant/openclaw/plugin/openclaw.plugin.json"),
    Path("bin/openclaw_service/assistant/openclaw/skills/registry.json"),
    Path("bin/openclaw_service/assistant/openclaw/skills/alert-tagging/references/rules.md"),
    Path("bin/openclaw_service/assistant/openclaw/skills/workbuddy-registry.json"),

}

IMPORTED_SKILLS_DIR = Path("bin/openclaw_service/assistant/openclaw/skills/workbuddy")

RUNTIME_TOOL_FILES = {

    Path("bin") / "tools" / "mock_lan_portal_pressure.py",
    Path("bin") / "tools" / "check_public_access.py",

}



RUNTIME_MODULE_TO_PACKAGE = {

    "PyQt6": "PyQt6",

    "watchdog": "watchdog",

    "requests": "requests",

    "urllib3": "urllib3",

    "httpx": "httpx",
    "websocket": "websocket-client",
    "websockets": "websockets==16.0",

    "cryptography": "cryptography",

    "PIL": "Pillow",
    "PIL.AvifImagePlugin": "Pillow>=11.3.0",
    "pillow_heif": "pillow-heif==1.8.1",

    "openpyxl": "openpyxl",
    "docx": "python-docx==1.2.0",
    "pptx": "python-pptx==1.0.2",
    "reportlab": "reportlab==4.4.10",

    "pypdf": "pypdf",
    "fastembed": "fastembed==0.9.0",
    "faiss": "faiss-cpu==1.15.1",
    "yaml": "PyYAML",

    "anyio": "anyio",

    "apscheduler": "APScheduler",

    "fastapi": "fastapi",

    "uvicorn": "uvicorn",

    "pydantic": "pydantic",
    "pydantic_ai": "pydantic-ai-slim[openai]==2.52.0",
    "mcp": "mcp==1.30.0",
    "markitdown": "markitdown[docx,xlsx,pptx,pdf]==0.1.8",
    "markdown_it": "markdown-it-py",
    "magika": "magika==0.6.2",
    "rapidocr": "rapidocr==3.10.0",
    "onnxruntime": "onnxruntime==1.23.2",
    "pypdfium2": "pypdfium2==5.14.0",
    "playwright": "playwright==1.63.0",
    "openai": "openai==3.22.1",

    "starlette": "starlette",

    "multipart": "python-multipart==0.0.22",

    "lark_oapi": "lark-oapi",

    "winocr": "winocr",

}



WINDOWS_RUNTIME_MODULE_TO_PACKAGE = {

    "win32api": "pywin32",

    "win32com.client": "pywin32",

    "win32gui": "pywin32",

    "win32job": "pywin32",

    "win32clipboard": "pywin32",

    "pythoncom": "pywin32",

    "pywintypes": "pywin32",

}



RUNTIME_PACKAGE_INSTALL_ORDER = [
    "docx", "pptx", "reportlab",

    "PyQt6",

    "watchdog",

    "requests",

    "urllib3",

    "httpx",
    "websocket",
    "websockets",

    "cryptography",

    "PIL",
    "PIL.AvifImagePlugin",
    "pillow_heif",

    "openpyxl",

    "pypdf",
    "fastembed",
    "faiss",
    "yaml",

    "anyio",

    "apscheduler",

    "pydantic",
    "pydantic_ai",
    "mcp",
    "markitdown", "markdown_it", "magika", "rapidocr", "onnxruntime", "pypdfium2", "playwright",
    "openai",

    "starlette",

    "multipart",

    "fastapi",

    "uvicorn",

    "lark_oapi",

]



if sys.platform == "win32":

    RUNTIME_MODULE_TO_PACKAGE.update(WINDOWS_RUNTIME_MODULE_TO_PACKAGE)

    for module_name in WINDOWS_RUNTIME_MODULE_TO_PACKAGE:

        if module_name not in RUNTIME_PACKAGE_INSTALL_ORDER:

            RUNTIME_PACKAGE_INSTALL_ORDER.append(module_name)



SMOKE_IMPORT_MODULES = [
    "markdown_it",
    "openclaw_service.__main__",
    "openclaw_service.server",
    "openclaw_service.client",
    "openclaw_service.protocol",
    "openclaw_service.store",
    "openclaw_service.bridge",
    "openclaw_service.launcher",
    "openclaw_service.update",
    "openclaw_service.gateway_log",
    "openclaw_service.diagnostics",
    "openclaw_service.diagnostic_store",
    "lan_bitable_template_portal.assistant_diagnostics_cloud",
    "openclaw_service.assistant.routes",
    "openclaw_service.assistant.lighthouse_knowledge_summary",
    "openclaw_service.assistant.lighthouse_knowledge_evidence",
    "lan_bitable_template_portal.sharing_question_import",
    "openclaw_service.assistant.lighthouse_query_intent",
    "openclaw_service.assistant.lighthouse_model_health",
    "openclaw_service.assistant.lighthouse_commands",
    "openclaw_service.assistant.lighthouse_shared_skills",
    "openclaw_service.assistant.lighthouse_extensions",
    "openclaw_service.assistant.lighthouse_mcp_builtin",
    "openclaw_service.assistant.lighthouse_mcp_office",
    "openclaw_service.assistant.lighthouse_mcp_public",
    "openclaw_service.assistant.lighthouse_document_tools",
    "openclaw_service.assistant.lighthouse_office_tools",
    "openclaw_service.assistant.lighthouse_diagrams",
    "lan_bitable_template_portal.lighthouse_bridge",
    "upload_event_module.services.event_relay_server",
    "upload_event_module.services.process_lifetime",
    "upload_event_module.ui.event_relay_bridge",
    "upload_event_module.ui.main_window",
    "upload_event_module.ui.main_window_clipboard",
    "upload_event_module.ui.main_window_records",
    "upload_event_module.ui.main_window_workflow",
    "upload_event_module.ui.main_window_ui",
    "upload_event_module.ui.main_window_runtime",
    "lan_bitable_template_portal.portal_service",
    "alarm_scan.routes",
    "alarm_scan.receiver",
    "lan_bitable_template_portal.server",
    "lan_bitable_template_portal.qt_event_delivery",
    "lan_bitable_template_portal.alarm_auto_routes",
    "lan_bitable_template_portal.repair_parts",
    "lan_bitable_template_portal.inspection_collection",
    "lan_bitable_template_portal.risk_inspection_imports",
    "lan_bitable_template_portal.learning_shift_storage",
    "lan_bitable_template_portal.learning_personnel_storage",
    "lan_bitable_template_portal.learning_delivery_status",
    "lan_bitable_template_portal.sharing_images",
    "lan_bitable_template_portal.sharing_material_images",
    "lan_bitable_template_portal.sharing_generation",
    "lan_bitable_template_portal.document_library_index",
    "upload_event_module.services.notice_cycle_warnings",
    "lan_bitable_template_portal.plan_convergence",
    "lan_bitable_template_portal.zhihang_data_routes",
    "lan_bitable_template_portal.dingtalk_sync_routes",
    "lan_bitable_template_portal.dingtalk_connector",
    "lan_bitable_template_portal.dingtalk_runtime",
    "lan_bitable_template_portal.dingtalk_login",
    "lan_bitable_template_portal.dingtalk_match",
    "lan_bitable_template_portal.dingtalk_binding",
    "lan_bitable_template_portal.dingtalk_deadlines",
    "lan_bitable_template_portal.dingtalk_recall",
    "lan_bitable_template_portal.dingtalk_inbox",
    "lan_bitable_template_portal.dingtalk_inbox_routes",
    "lan_bitable_template_portal.dingtalk_import",
    "lan_bitable_template_portal.dingtalk_duplicates",
    "lan_bitable_template_portal.dingtalk_ea118",
    "lan_bitable_template_portal.dingtalk_events",
    "openclaw_service.assistant.lighthouse_event_specialty",
    "openclaw_service.assistant.lighthouse_statistics",
    "lan_bitable_template_portal.assistant_monthly_tables",
    "lan_bitable_template_portal.assistant_evidence",
    "openclaw_service.assistant.lighthouse_project",
    "openclaw_service.assistant.lighthouse_dialog",
    "openclaw_service.assistant.lighthouse_analytics",
    "lan_bitable_template_portal.assistant_operations",
    "lan_bitable_template_portal.assistant_relations",
    "lan_bitable_template_portal.assistant_graph",
    "lan_bitable_template_portal.assistant_crosscheck",
    "openclaw_service.assistant.lighthouse_investigate",
    "openclaw_service.assistant.lighthouse_chart",
    "openclaw_service.assistant.lighthouse_insights",
    "openclaw_service.assistant.lighthouse_periods",
    "lan_bitable_template_portal.dingtalk_reconcile",
    "lan_bitable_template_portal.dingtalk_auto",
    "lan_bitable_template_portal.dingtalk_export",
    "lan_bitable_template_portal.dingtalk_sync",
    "lan_bitable_template_portal.dingtalk_drill",
    "lan_bitable_template_portal.zhihang_data_sync",
    "lan_bitable_template_portal.zhihang_data_sources",
    "lan_bitable_template_portal.zhihang_change_deadlines",
    "lan_bitable_template_portal.zhihang_h_drill",
    "lan_bitable_template_portal.zhihang_data_cards",
    "lan_bitable_template_portal.zhihang_data_digest",
    "lan_bitable_template_portal.tool_workspace",
    "lan_bitable_template_portal.tool_review_cards",
    "lan_bitable_template_portal.tool_result_notices",
    "lan_bitable_template_portal.tool_workspace_workbook",
    "lan_bitable_template_portal.tool_form_titles",
    "lan_bitable_template_portal.tool_self_check_routes",
    "lan_bitable_template_portal.change_screenshot_cards",
    "lan_bitable_template_portal.plan_convergence_recipients",
    "lan_bitable_template_portal.notice_recipients",
    "lan_bitable_template_portal.notice_alert_tags",
    "lan_bitable_template_portal.planned_notice_deadlines",
    "lan_bitable_template_portal.learning_group_digest",
    "lan_bitable_template_portal.signature_management",
    "lan_bitable_template_portal.signature_usage_cards",
    "lan_bitable_template_portal.feishu_card_lifetime",
    "lan_bitable_template_portal.personnel_source",
    "lan_bitable_template_portal.signature_access",
    "lan_bitable_template_portal.lighthouse_routes",
    "lan_bitable_template_portal.lighthouse_appearance",
    "lan_bitable_template_portal.lighthouse_widget",
    "lan_bitable_template_portal.lighthouse_model",
    "lan_bitable_template_portal.lighthouse_notice_sop",
    "lan_bitable_template_portal.lighthouse_notice_identity",
    "lan_bitable_template_portal.lighthouse_water",
    "lan_bitable_template_portal.lighthouse_downloads",
    "lan_bitable_template_portal.lighthouse_queries",
    "lan_bitable_template_portal.lighthouse_stream",
    "lan_bitable_template_portal.lighthouse_gateway",
    "lan_bitable_template_portal.lighthouse_runtime",
    "lan_bitable_template_portal.lighthouse_startup_log",
    "lan_bitable_template_portal.lighthouse_openclaw",
    "lan_bitable_template_portal.lighthouse_public",
    "lan_bitable_template_portal.lighthouse_distribution",
    "lan_bitable_template_portal.pre_shift_photo",
    "lan_bitable_template_portal.pre_shift_location",
    "lan_bitable_template_portal.pre_shift_location_distribution",
    "lan_bitable_template_portal.lighthouse_skills",
    "clipflow_backend.main",
    "clipflow_backend.process_controller",
    "lan_bitable_template_portal.cabinet_power_batches",
    "lan_bitable_template_portal.cabinet_power_evidence",
    "lan_bitable_template_portal.cabinet_power_text",
    "pypdf",
    "fastembed",
    "faiss",
    "lark_oapi",
]

PACKAGING_PREFLIGHT_MODULES = [
    "markdown_it",
    "mcp",
    "docx", "pptx", "reportlab",
    "yaml",
    "openpyxl",
    "pydantic_ai",
    "openai",
    "httpx",
    "websocket",
    "websockets",
    "anyio",
    "apscheduler",
    "pydantic",
    "starlette",
    "multipart",
    "fastapi",
    "uvicorn",
    "lark_oapi",
    "pypdf",
    "fastembed",
    "faiss",
]




def log(msg: str) -> None:

    print(f"[Package] {msg}", flush=True)





def _extract_base_tag(base_build_id: str) -> str:

    if not base_build_id:

        return ""

    for prefix in (f"{APP_NAME}_portable_", f"{APP_NAME}_"):

        if base_build_id.startswith(prefix):

            return base_build_id[len(prefix) :]

    return base_build_id





def _extract_major_version(version_text: str) -> int:

    text = version_text or ""

    match = re.search(r"_V(\d+)", text, re.IGNORECASE)

    if match:

        try:

            return int(match.group(1))

        except Exception:

            return DEFAULT_MAJOR_VERSION

    return DEFAULT_MAJOR_VERSION





def _safe_int(value, default: int = 0) -> int:

    try:

        return int(value)

    except Exception:

        return default





def _build_display_version(

    major_version: int, patch_version: int, build_date: str

) -> str:

    major_value = _safe_int(major_version, DEFAULT_MAJOR_VERSION)

    patch_value = _safe_int(patch_version, 0)

    date_value = (build_date or "").strip()

    if len(date_value) != 8 or not date_value.isdigit():

        date_value = time.strftime("%Y%m%d")

    return f"V{major_value}.{patch_value}.{date_value}"





def format_dist_name(timestamp: str, base_build_id: str) -> str:

    if VERSION_NAMING == "timestamp":

        return f"{APP_NAME}_portable_{timestamp}"

    if VERSION_NAMING == "base_ts":

        base_tag = _extract_base_tag(base_build_id) or timestamp

        return f"{APP_NAME}_M{base_tag}_S{timestamp}"

    if VERSION_NAMING == "base_simple":

        base_tag = base_build_id or f"{APP_NAME}_V1"

        return f"{base_tag}_{timestamp}"

    return f"{APP_NAME}_portable_{timestamp}"





def _read_build_meta(meta_path: Path) -> dict:

    if not meta_path.exists():

        return {}

    try:

        return json.loads(meta_path.read_text(encoding="utf-8"))

    except Exception:

        return {}


def _load_patch_sequence_state() -> dict:

    if not PATCH_SEQUENCE_STATE_FILE.exists():

        return {}

    try:

        data = json.loads(PATCH_SEQUENCE_STATE_FILE.read_text(encoding="utf-8"))

        return data if isinstance(data, dict) else {}

    except Exception:

        return {}


def _save_patch_sequence_state(state: dict) -> None:
    release_journal.write_json(PATCH_SEQUENCE_STATE_FILE, state)


def _patch_sequence_key(base_build_id: str, major_version: int) -> str:

    key = (base_build_id or "").strip()

    if key:

        return key

    return f"{APP_NAME}_V{_safe_int(major_version, DEFAULT_MAJOR_VERSION)}"


def _resolve_base_patch_version(
    sequence_key: str, *, baseline_patch_version: int
) -> int:

    baseline_value = _safe_int(baseline_patch_version, 0)

    state = _load_patch_sequence_state()

    entry = state.get(sequence_key)

    if not isinstance(entry, dict):

        return baseline_value

    state_patch_value = _safe_int(entry.get("patch_version"), 0)

    return max(baseline_value, state_patch_value)





def _compute_ui_version(root_dir: Path) -> str:

    hasher = hashlib.sha256()

    ui_root = root_dir / "bin" / "upload_event_module" / "ui"

    web_root = root_dir / "bin" / "upload_event_module" / "web"

    tracked_files: list[Path] = []

    for base in (ui_root, web_root):

        if not base.exists():

            continue

        for path in base.rglob("*"):

            if path.is_file():

                tracked_files.append(path)

    tracked_files.sort()

    for path in tracked_files:

        try:

            rel = path.relative_to(root_dir)

        except Exception:

            rel = path

        hasher.update(str(rel).replace("\\", "/").encode("utf-8"))

        with path.open("rb") as f:

            for chunk in iter(lambda: f.read(1024 * 1024), b""):

                hasher.update(chunk)

    digest = hasher.hexdigest()

    return digest[:12]





def write_build_meta(
    target_dir: Path,
    build_id: str,
    *,

    base_build_id: str = "",

    venv_hash: str = "",

    major_version: int = DEFAULT_MAJOR_VERSION,

    patch_version: int = 0,

    display_version: str = "",

    ui_version: str = "",

) -> None:

    major_value = _safe_int(major_version, DEFAULT_MAJOR_VERSION)

    patch_value = _safe_int(patch_version, 0)

    display_value = (display_version or "").strip() or _build_display_version(

        major_value,

        patch_value,

        time.strftime("%Y%m%d"),

    )

    meta = {

        "app_name": APP_NAME,

        "build_id": build_id,

        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),

        "major_version": major_value,

        "patch_version": patch_value,

        "display_version": display_value,

        "ui_version": (ui_version or "").strip(),

    }

    if base_build_id:

        meta["base_build_id"] = base_build_id

    if venv_hash:

        meta["venv_hash"] = venv_hash

    meta_dir = target_dir / "bin"

    meta_dir.mkdir(parents=True, exist_ok=True)

    (meta_dir / "build_meta.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _advance_local_patch_sequence(
    sequence_key: str,
    *,
    target_patch_version: int,
    target_display_version: str = "",
    major_version: int = DEFAULT_MAJOR_VERSION,
    base_build_id: str = "",
) -> bool:
    target_patch_value = _safe_int(target_patch_version, 0)
    if target_patch_value <= 0:
        return False
    state = _load_patch_sequence_state()
    entry = state.get(sequence_key)
    if not isinstance(entry, dict):
        entry = {}
    current_patch_value = _safe_int(entry.get("patch_version"), 0)
    if current_patch_value >= target_patch_value:
        return False
    major_value = _safe_int(major_version, _extract_major_version(base_build_id))
    display_value = (target_display_version or "").strip() or _build_display_version(
        major_value,
        target_patch_value,
        time.strftime("%Y%m%d"),
    )
    entry["base_build_id"] = (base_build_id or "").strip()
    entry["major_version"] = major_value
    entry["patch_version"] = target_patch_value
    entry["display_version"] = display_value
    entry["updated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    state[sequence_key] = entry
    _save_patch_sequence_state(state)
    return True


def write_patch_meta(
    patch_dir: Path,
    *,
    base_build_id: str = "",

    min_version: str = "",

    target_build_id: str = "",

    venv_hash: str = "",

    base_venv_hash: str = "",

    include_venv: bool = False,

    major_version: int = DEFAULT_MAJOR_VERSION,

    base_patch_version: int = 0,

    target_patch_version: int = 1,

    target_display_version: str = "",

    base_ui_version: str = "",

    target_ui_version: str = "",

    ui_changed: bool = False,

    restart_required: bool = False,

    force_ui_update: bool = False,

    required_packages: list[str] | None = None,

    module_to_package: dict[str, str] | None = None,

    python_version: str = "",

) -> None:

    major_value = _safe_int(major_version, DEFAULT_MAJOR_VERSION)

    base_patch_value = _safe_int(base_patch_version, 0)

    target_patch_value = _safe_int(target_patch_version, base_patch_value + 1)

    display_value = (target_display_version or "").strip() or _build_display_version(

        major_value,

        target_patch_value,

        time.strftime("%Y%m%d"),

    )

    min_version_value = (min_version or "").strip()

    meta = {

        "app_name": APP_NAME,

        "min_version": min_version_value,

        "target_version": target_build_id,

        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),

        "restart_required": bool(ui_changed or restart_required),

        "include_venv": include_venv,

        "major_version": major_value,

        "base_patch_version": base_patch_value,

        "target_patch_version": target_patch_value,

        "target_display_version": display_value,

        "base_ui_version": (base_ui_version or "").strip(),

        "target_ui_version": (target_ui_version or "").strip(),

        "ui_changed": bool(ui_changed),

        "force_ui_update": bool(force_ui_update),

        "required_packages": list(required_packages or []),

        "module_to_package": dict(module_to_package or {}),

        "python_version": (python_version or "").strip(),

    }

    meta["file_sha256"] = {
        path.relative_to(patch_dir).as_posix(): _hash_file(path)
        for path in sorted(patch_dir.rglob("*"))
        if path.is_file() and path.name != "patch_meta.json"
    }

    journal_path = patch_dir / release_journal.BUNDLE_PATH
    if journal_path.is_file():
        meta["release_journal_bundle"] = {
            "kind": release_journal.read_json(journal_path)["kind"],
            "sha256": _hash_file(journal_path),
        }

    if venv_hash:

        meta["venv_hash"] = venv_hash

    if base_venv_hash:

        meta["base_venv_hash"] = base_venv_hash

    meta_dir = patch_dir / "bin"

    meta_dir.mkdir(parents=True, exist_ok=True)

    (meta_dir / "patch_meta.json").write_text(

        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"

    )





def _find_build_python() -> Path | None:

    candidates: list[Path] = []

    env_python = (os.environ.get("PACKAGE_BUILD_PYTHON") or "").strip()

    if env_python:

        candidates.append(Path(env_python))

    project_python = _find_dist_venv_python(PROJECT_ROOT)
    if project_python:
        candidates.append(project_python)

    candidates.append(PREFERRED_BUILD_PYTHON)

    current_python = (sys.executable or "").strip()

    if current_python:

        candidates.append(Path(current_python))

    candidates.extend(

        [

            BIN_DIR / ".venv" / "Scripts" / "python.exe",

            BIN_DIR / ".venv" / "bin" / "python",

            PROJECT_ROOT / ".venv" / "Scripts" / "python.exe",

            PROJECT_ROOT / ".venv" / "bin" / "python",

        ]

    )

    seen: set[str] = set()

    for path in candidates:

        normalized = str(path).strip()

        if not normalized or normalized in seen:

            continue

        seen.add(normalized)

        if path.exists():

            return path

    return None





def _find_dist_venv_python(dist_dir: Path) -> Path | None:

    candidates = [

        dist_dir / "bin" / ".venv" / "Scripts" / "python.exe",

        dist_dir / "bin" / ".venv" / "bin" / "python",

        dist_dir / ".venv" / "Scripts" / "python.exe",

        dist_dir / ".venv" / "bin" / "python",

    ]

    for path in candidates:

        if path.exists():

            return path

    return None





def _run_cmd(

    args: list[str], *, log_output_on_error: bool = True, cwd: Path | None = None

) -> bool:

    try:

        result = subprocess.run(

            args,

            capture_output=True,

            text=True,

            encoding="utf-8",

            errors="ignore",

            check=False,

            cwd=str(cwd) if cwd else None,

            env={**os.environ, "PYTHONNOUSERSITE": "1"},

        )

    except Exception as exc:

        log(f"命令执行失败: {exc}")

        return False



    if result.returncode != 0:

        if log_output_on_error and result.stdout.strip():

            log(f"标准输出:\n{result.stdout.strip()}")

        if log_output_on_error and result.stderr.strip():

            log(f"标准错误:\n{result.stderr.strip()}")

        return False

    return True





def _run_cmd_capture(args: list[str], *, cwd: Path | None = None) -> tuple[bool, str]:

    try:

        result = subprocess.run(

            args,

            capture_output=True,

            text=True,

            encoding="utf-8",

            errors="ignore",

            check=False,

            cwd=str(cwd) if cwd else None,

            env={**os.environ, "PYTHONNOUSERSITE": "1"},

        )

    except Exception as exc:

        log(f"命令执行失败: {exc}")

        return False, ""



    if result.returncode != 0:

        if result.stdout.strip():

            log(f"标准输出:\n{result.stdout.strip()}")

        if result.stderr.strip():

            log(f"标准错误:\n{result.stderr.strip()}")

        return False, ""

    return True, result.stdout





def _get_venv_hash(venv_python: Path) -> str:

    ok, output = _run_cmd_capture([str(venv_python), "-m", "pip", "freeze"])

    if not ok:

        return ""

    lines = [line.strip() for line in output.splitlines() if line.strip()]

    lines.sort()

    digest = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()

    return digest





def _missing_runtime_modules(venv_python: Path) -> list[str]:
    return _missing_selected_modules(venv_python, list(RUNTIME_MODULE_TO_PACKAGE))


def _missing_selected_modules(venv_python: Path, modules: list[str]) -> list[str]:
    # Match startup's lightweight dependency check. Runtime imports and behavior
    # are checked by the separate smoke check and preflight tests.
    script_lines = [
        "import importlib.util",
        "import importlib.metadata",
        "pinned = {'pydantic_ai': ('pydantic-ai-slim', '2.52.0'), 'openai': ('openai', '3.22.1'), 'websockets': ('websockets', '16.0'), 'multipart': ('python-multipart', '0.0.22'), 'mcp': ('mcp', '1.30.0')}",
        "pinned.update({'markitdown': ('markitdown', '0.1.8'), 'magika': ('magika', '0.6.2'), 'rapidocr': ('rapidocr', '3.10.0'), 'onnxruntime': ('onnxruntime', '1.23.2'), 'pypdfium2': ('pypdfium2', '5.14.0')})",
        "pinned['playwright'] = ('playwright', '1.63.0')",
        "mods = " + repr(modules),
        "missing = []",
        "for name in mods:",
        "    try:",
        "        if importlib.util.find_spec(name) is None: missing.append(name)",
        "        elif name in pinned and importlib.metadata.version(pinned[name][0]) != pinned[name][1]: missing.append(name)",
        "        elif name == 'markitdown' and any(importlib.util.find_spec(dep) is None for dep in ('mammoth', 'pandas', 'pdfplumber', 'dateutil')): missing.append(name)",
        "    except Exception:",
        "        missing.append(name)",
        "print('\\n'.join(missing))",
    ]
    ok, output = _run_cmd_capture([str(venv_python), "-c", "\n".join(script_lines)])
    if not ok:
        return modules
    return [line.strip() for line in output.splitlines() if line.strip()]


def _ensure_packaging_preflight_dependencies(python_exe: Path | None = None) -> None:
    python_exe = python_exe or _find_build_python() or Path(sys.executable)
    missing = _missing_selected_modules(python_exe, PACKAGING_PREFLIGHT_MODULES)
    if not missing:
        return

    packages = list(
        dict.fromkeys(
            RUNTIME_MODULE_TO_PACKAGE[m]
            for m in PACKAGING_PREFLIGHT_MODULES
            if m in missing and m in RUNTIME_MODULE_TO_PACKAGE
        )
    )
    if not packages:
        return

    log("发布就绪检查缺少依赖，先补齐: " + ", ".join(packages))
    if WHEELS_DIR.exists():
        _pip_install_packages(python_exe, packages, use_local_wheels=True)

    missing_after_wheels = _missing_selected_modules(python_exe, PACKAGING_PREFLIGHT_MODULES)
    if not missing_after_wheels:
        log("发布就绪检查依赖已从本地 wheels 补齐。")
        return

    packages_after_wheels = list(
        dict.fromkeys(
            RUNTIME_MODULE_TO_PACKAGE[m]
            for m in PACKAGING_PREFLIGHT_MODULES
            if m in missing_after_wheels and m in RUNTIME_MODULE_TO_PACKAGE
        )
    )
    if packages_after_wheels:
        _pip_install_packages(python_exe, packages_after_wheels, use_local_wheels=False)

    final_missing = _missing_selected_modules(python_exe, PACKAGING_PREFLIGHT_MODULES)
    if final_missing:
        missing_text = ", ".join(RUNTIME_MODULE_TO_PACKAGE.get(m, m) for m in final_missing)
        raise RuntimeError(f"发布就绪检查依赖缺失: {missing_text}")





def _pip_install_packages(

    venv_python: Path, packages: list[str], *, use_local_wheels: bool

) -> bool:

    if not packages:

        return True

    args = [str(venv_python), "-m", "pip", "install"]

    if use_local_wheels:

        args.extend(["--no-index", "--find-links", str(WHEELS_DIR)])

    args.extend(packages)

    return _run_cmd(args)





def _verify_runtime_imports(venv_python: Path, project_root: Path) -> bool:

    script_lines = [

        "import importlib",
        "import os, tempfile",
        "isolated_data = tempfile.TemporaryDirectory(prefix='clipflow_imports_')",
        "os.environ['CLIPFLOW_DATA_DIR'] = isolated_data.name",

        "import pathlib",

        "import sys",

        f"root = pathlib.Path(r'''{str(project_root)}''')",

        "sys.path.insert(0, str(root / 'bin'))",

        "mods = " + repr(SMOKE_IMPORT_MODULES),

        "errors = []",

        "for m in mods:",

        "    try:",

        "        importlib.import_module(m)",

        "    except Exception as exc:",

        "        errors.append(f'{m}: {exc!r}')",

        "if errors:",

        "    print('\\n'.join(errors))",

        "    raise SystemExit(2)",

    ]

    return _run_cmd([str(venv_python), "-c", "\n".join(script_lines)])





def ensure_runtime_dependencies(venv_python: Path) -> None:

    missing = _missing_runtime_modules(venv_python)

    if not missing:

        log("运行时依赖已安装。")

        return



    missing_pkgs = list(

        dict.fromkeys(

            [

                RUNTIME_MODULE_TO_PACKAGE[m]

                for m in RUNTIME_PACKAGE_INSTALL_ORDER

                if m in missing

            ]

        )

    )

    log(f"缺少运行时依赖: {', '.join(missing_pkgs)}")



    if WHEELS_DIR.exists():

        log("正在从本地 wheels 安装运行时依赖...")

        _pip_install_packages(venv_python, missing_pkgs, use_local_wheels=True)



    missing_after_wheels = _missing_runtime_modules(venv_python)

    if not missing_after_wheels:

        log("已从本地 wheels 安装运行时依赖。")

        return



    missing_after_wheels_pkgs = list(

        dict.fromkeys(

            [

                RUNTIME_MODULE_TO_PACKAGE[m]

                for m in RUNTIME_PACKAGE_INSTALL_ORDER

                if m in missing_after_wheels

            ]

        )

    )

    log(

        "本地 wheels 安装后仍缺少依赖，回退到 PyPI 安装: "

        + ", ".join(missing_after_wheels_pkgs)

    )

    _pip_install_packages(

        venv_python, missing_after_wheels_pkgs, use_local_wheels=False

    )



    final_missing = _missing_runtime_modules(venv_python)

    if final_missing:

        missing_text = ", ".join(RUNTIME_MODULE_TO_PACKAGE[m] for m in final_missing)

        raise RuntimeError(f"运行时依赖安装不完整: {missing_text}")



    log("运行时依赖安装完成。")


@lru_cache(maxsize=4)
def _registered_skill_resources(registry_path: str, modified: int, size: int) -> frozenset[str]:
    if size > 1024 * 1024:
        raise RuntimeError('WorkBuddy skill registry exceeds packaging limit')
    records = json.loads(Path(registry_path).read_text(encoding='utf-8'))
    if not isinstance(records, list) or len(records) > 40:
        raise RuntimeError('WorkBuddy skill registry is invalid')
    result = set()
    for record in records:
        name = record.get('name', '')
        if not re.fullmatch(r'[a-z][a-z0-9-]{0,60}', name) or record.get('kind') != 'workflow_guide':
            raise RuntimeError('WorkBuddy skill registry entry is invalid')
        prefix = 'workbuddy/' + name + '/'
        for value in [record.get('path', ''), *record.get('references', [])]:
            if not isinstance(value, str) or not value.startswith(prefix) or '\\' in value or '..' in Path(value).parts:
                raise RuntimeError('WorkBuddy skill resource path is invalid')
            result.add(value)
    return frozenset(result)


def _is_development_only_path(path: Path, root: Path, *, relative_path: Path | None = None) -> bool:
    try:
        rel = relative_path if relative_path is not None else path.resolve().relative_to(root.resolve())
    except Exception:
        return False
    if rel in FORCE_PATCH_INCLUDE_FILES:
        return False
    if packaging_preflight.local_output_path(rel):
        return True
    parts = tuple(part.lower() for part in rel.parts)
    if not parts:
        return False
    if parts[0] in {
        ".codex-audit", ".pytest_cache", "docs", ".deepcode", ".agents", ".codex", ".claude",
        ".browser-screenshots", ".playwright-cli", ".playwright-mcp", "artifacts",
        ".tmp-sharing-v2-out", "qwenwork", "交付快照", "灯塔汇报-index.html", "灯塔汇报-重构交付",
    } or parts[0].startswith((".patch-", ".codex-review-", "_backup_灯塔汇报_")):
        return True
    if parts[:2] in {("bin", "tests"), ("bin", "output")}:
        return True
    if parts[:2] == ("bin", "inventory_stocktake_engine") and len(parts) > 2:
        return len(parts) != 3 or parts[2] not in STOCKTAKE_ENGINE_FILES
    if len(parts) == 2 and parts[0] == "bin":
        if parts[1].startswith("test_") or parts[1] == "mock_lan_notice_pressure.py":
            return True
    if parts[:2] == ("bin", "tools") and len(parts) > 2:
        return rel not in RUNTIME_TOOL_FILES
    frontend = ("bin", "lan_bitable_template_portal", "frontend")
    if parts[:3] == frontend and len(parts) > 3 and parts[3] not in {"data", "dist"}:
        return True
    name = path.name.lower()
    if parts[:5] == ('bin', 'openclaw_service', 'assistant', 'openclaw', 'skills') and name == 'skill.md':
        return False
    if parts[:5] == ('bin', 'openclaw_service', 'assistant', 'openclaw', 'skills'):
        registry = root / 'bin/openclaw_service/assistant/openclaw/skills/workbuddy-registry.json'
        if registry.is_file():
            stamp = registry.stat()
            registered = _registered_skill_resources(str(registry), stamp.st_mtime_ns, stamp.st_size)
            if Path(*rel.parts[5:]).as_posix() in registered:
                return False
            if len(parts) > 5 and parts[5] == 'workbuddy' and path.is_file():
                return True
    return (
        ".legacy_conflict_" in name
        or name == ".gitignore"
        or path.suffix.lower() in {".log", ".map", ".md"}
    )





def _ignore_names(dirpath: str, names: list[str]) -> set[str]:

    ignore = set()

    base = Path(dirpath)

    for name in names:

        if (base / name).resolve() == (PROJECT_ROOT / IMPORTED_SKILLS_DIR).resolve():
            ignore.add(name)
            continue

        if _is_runtime_data_path(base / name, PROJECT_ROOT):
            ignore.add(name)
            continue

        if _is_development_only_path(base / name, PROJECT_ROOT):

            ignore.add(name)

            continue

        if name in EXCLUDE_DIR_NAMES or name in EXCLUDE_FILES:

            ignore.add(name)

            continue



        if name in ("build", "dist") and base.name == "bin":

            ignore.add(name)

            continue

        if name == "data" and base.name in {"bin", PROJECT_ROOT.name}:

            ignore.add(name)

            continue



        if name.endswith((".pyc", ".pyo")):

            ignore.add(name)

            continue



    return ignore





def _has_relative_prefix(parts: tuple[str, ...], prefix: tuple[str, ...]) -> bool:

    if not prefix or len(parts) < len(prefix):

        return False

    lowered = tuple(str(part).lower() for part in parts)

    lowered_prefix = tuple(str(part).lower() for part in prefix)

    return lowered[: len(lowered_prefix)] == lowered_prefix


def _is_runtime_data_path(path: Path, root: Path | None = None, *, relative_path: Path | None = None) -> bool:

    try:

        parts = (relative_path if relative_path is not None else path.resolve().relative_to((root or PROJECT_ROOT).resolve())).parts

    except Exception:

        parts = path.parts

    if any(_has_relative_prefix(parts, prefix) for prefix in RUNTIME_DATA_DIR_PARTS):

        return True

    lowered_parts = tuple(str(part).lower() for part in parts)
    if {".dws", "dws-runtime-cache"}.intersection(lowered_parts):
        return True

    if {"inventory-stocktake-photos", "stocktake-runtime-cache", "stocktake-local-authority"}.intersection(lowered_parts):
        return True
    name = path.name.lower()
    if (name in {"inventory-stocktake-ledger.json", "inventory-stocktake-frozen-reference.json",
                 "stocktake-reminder-authority.json", "warehouse-responsibility.json"}
            or name.startswith(("inventory-stocktake-ledger.json.", "inventory-stocktake-frozen-reference.json.",
                                ".stocktake-authority-"))):
        return True
    if name == ".env" or (name.startswith(".env.") and name not in {".env.example", ".env.sample", ".env.template"}):
        return True
    if "tool_management_archives" in lowered_parts[:-1]:
        return True

    for index, part in enumerate(lowered_parts[:-1]):

        if part == "bin" and lowered_parts[index + 1] == "data":

            return True

    return path.name.lower().endswith(tuple(RUNTIME_DATA_SUFFIXES))


def _scan_runtime_data_files(root: Path) -> list[Path]:

    root = Path(root)

    if not root.exists():

        return []

    found: list[Path] = []

    for path in root.rglob("*"):

        if path.is_dir():

            continue

        if _is_runtime_data_path(path, root, relative_path=path.relative_to(root)):

            found.append(path)

    return found


def _assert_no_runtime_data_in_output(root: Path, label: str) -> None:

    found = _scan_runtime_data_files(root)

    if found:

        preview = ", ".join(str(path.relative_to(root)) for path in found[:10])

        more = "" if len(found) <= 10 else f" 等 {len(found)} 个文件"

        raise RuntimeError(

            f"{label}包含运行数据文件，已中止打包，避免覆盖用户现场数据: {preview}{more}"

        )

    log(f"{label}运行数据排除检查通过。")


def _assert_stocktake_engine_in_output(root: Path, *, archive_source: dict | None = None) -> None:
    relative = Path("bin/inventory_stocktake_engine")
    if not ((PROJECT_ROOT / relative).exists() or
            (PROJECT_ROOT / "bin/lan_bitable_template_portal/inventory_stocktake_portal.py").exists()):
        return
    engine = root / relative
    archive = engine / "engine-runtime-win64.zip"
    missing = sorted(name for name in STOCKTAKE_ENGINE_FILES
                     if not (engine / name).is_file() and not (archive_source and name == archive.name))
    if missing:
        raise RuntimeError("库存盘点运行文件缺失：" + "、".join(missing))
    proof = json.loads((engine / "runtime-bundle-proof.json").read_text(encoding="utf8"))
    if archive_source:
        if archive.exists() or proof.get("archive_source") != archive_source:
            raise RuntimeError("精简补丁的盘点运行包来源不一致。")
        return
    if (proof.get("archive") != archive.name or proof.get("bytes") != archive.stat().st_size
            or proof.get("sha256") != _hash_file(archive)):
        raise RuntimeError("库存盘点运行包与随包摘要不一致。")


def _published_stocktake_archive_source() -> dict | None:
    """Reuse only byte-identical runtime from a locally verified Feishu release."""
    engine = Path("bin/inventory_stocktake_engine")
    member = engine / "engine-runtime-win64.zip"
    if not (PROJECT_ROOT / member).is_file():
        return None
    _assert_stocktake_engine_in_output(PROJECT_ROOT)
    current = _read_build_meta(PROJECT_ROOT / engine / "runtime-bundle-proof.json")
    try:
        previous_zip, _, previous = _load_existing_patch()
        if previous.get("update_source") != "feishu" or not previous.get("feishu_patch"):
            return None
        prefix = previous["target_version"] + "_patch_only/"
        with zipfile.ZipFile(previous_zip) as archive:
            proof = json.loads(archive.read(prefix + (engine / "runtime-bundle-proof.json").as_posix()))
            if any(proof.get(key) != current.get(key) for key in ("archive", "bytes", "sha256")):
                return None
            if proof.get("archive_source"):
                # A preceding compact patch points directly to its full archive.
                return proof["archive_source"]
            entry = archive.getinfo(prefix + member.as_posix())
            with archive.open(entry) as stream:
                if entry.file_size != current["bytes"] or hashlib.file_digest(stream, "sha256").hexdigest() != current["sha256"]:
                    return None
        return {key: previous[key] for key in ("target_version", "zip_size", "zip_sha256", "feishu_patch")}
    except (OSError, KeyError, ValueError, RuntimeError, zipfile.BadZipFile):
        return None


def _assert_no_development_files_in_output(root: Path, label: str) -> None:
    found = [
        path
        for path in Path(root).rglob("*")
        if path.is_file() and _is_development_only_path(path, Path(root), relative_path=path.relative_to(root))
    ]
    if found:
        preview = ", ".join(str(path.relative_to(root)) for path in found[:10])
        raise RuntimeError(f"{label}包含开发文件，已中止打包: {preview}")
    log(f"{label}开发文件排除检查通过。")


def _assert_project_iterator_excludes_runtime_data() -> None:

    leaked = [
        path
        for path in _iter_project_files(PROJECT_ROOT, exclude_venv=True)
        if _is_runtime_data_path(path, PROJECT_ROOT, relative_path=path.relative_to(PROJECT_ROOT))
    ]

    if leaked:

        preview = ", ".join(str(path.relative_to(PROJECT_ROOT)) for path in leaked[:10])

        raise RuntimeError(f"源码复制列表包含运行数据，已中止: {preview}")

    log("源码复制列表运行数据排除检查通过。")


def _run_preflight_check(args: list[str], **kwargs) -> None:
    explicit_env = 'env' in kwargs
    kwargs['env'] = {**kwargs.get('env', os.environ), 'PYTHONNOUSERSITE': '1'}
    label = (f"{args[3]} 等 {len(args) - 3} 个测试模块" if args[1:3] == ["-m", "unittest"]
             else "Python 语法检查" if args[1] == "-c" else Path(args[1]).name)
    started = time.monotonic()
    log(f"检查开始: {label}")
    try:
        if args[1:3] == ["-m", "unittest"]:
            _run_preflight_test_shards(args, **kwargs)
        else:
            with tempfile.TemporaryDirectory(prefix="clipflow_preflight_") as directory:
                if not explicit_env:
                    kwargs['env'] = {**kwargs['env'], 'CLIPFLOW_DATA_DIR': directory}
                subprocess.run(args, **kwargs)
    finally:
        log(f"检查耗时: {label}，{time.monotonic() - started:.1f} 秒")


def _run_preflight_test_shards(args: list[str], **kwargs) -> None:
    modules = args[3:]
    shard_size = min(8, max(1, (len(modules) + PREFLIGHT_WORKERS - 1) // PREFLIGHT_WORKERS))
    shards = [modules[index:index + shard_size] for index in range(0, len(modules), shard_size)]
    output_lock = threading.Lock()
    failures = []

    def run_shard(index, names):
        label = f"测试组 {index + 1}/{len(shards)}: {names[0]} 等 {len(names)} 项"
        started = time.monotonic()
        with output_lock:
            log(f"{label} 开始")
        with tempfile.TemporaryDirectory(prefix="clipflow_preflight_") as directory:
            env = dict(kwargs.get("env", os.environ))
            env.update(CLIPFLOW_DATA_DIR=directory, PYTHONIOENCODING="utf-8", PYTHONNOUSERSITE="1")
            options = {**kwargs, "env": env}
            with tempfile.TemporaryFile(mode="w+", encoding="utf-8", errors="replace") as output:
                failed = False
                try:
                    subprocess.run(args[:3] + names, **options, stdout=output,
                                   stderr=subprocess.STDOUT, timeout=900)
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                    failed = True
                    raise
                finally:
                    output.seek(0)
                    detail = output.read()
                    with output_lock:
                        print(detail, end="", flush=True)
                        if failed:
                            failures.append((label, detail))
                        log(f"{label} 耗时 {time.monotonic() - started:.1f} 秒")

    log(f"测试分组并行执行，最多 {PREFLIGHT_WORKERS} 个进程，各组使用独立临时数据。")
    try:
        with ThreadPoolExecutor(max_workers=PREFLIGHT_WORKERS) as pool:
            futures = [pool.submit(run_shard, index, names) for index, names in enumerate(shards)]
            try:
                for future in as_completed(futures):
                    future.result()
            except BaseException:
                for future in futures:
                    future.cancel()
                raise
    finally:
        # Repeat failures after running siblings finish, not before later OK logs.
        for label, detail in failures:
            log(f"未通过: {label}，已停止打包。失败详情：")
            start = re.search(r"(?m)^={10,}\r?\n(?:FAIL|ERROR):", detail)
            print(detail[start.start():] if start else detail[-6000:], end="\n", flush=True)


FRONTEND_PREFLIGHT_SCRIPTS = (
    "check-test-server-ports.mjs",
    "check-workspace-palettes.mjs",
    "check-workspace-navigation.mjs", "check-login-version-switch.mjs", "check-legacy-module-entry.mjs",
    "check-notice-photo-paste.mjs", "check-legacy-notice-cycle.mjs", "check-notice-cycle-warnings.mjs",
    "check-account-fixed-duty.mjs", "check-assistant-shared-query.mjs", "check-repair-overview.mjs",
    "check-document-library-all-scopes.mjs", "check-document-library-resilience.mjs",
    "check-learning-sharing-types.mjs", "check-learning-sharing-resilience.mjs", "check-learning-question-import.mjs", "check-learning-daily-entry.mjs",
    "check-pre-shift-edits.mjs", "check-repair-plan-binding.mjs", "check-notice-convergence-confirmation.mjs",
    "check-notice-draft-scope.mjs", "check-inspection-live-start.mjs", "check-workbench-role-layout.mjs",
)


def _run_frontend_notice_navigation_checks(selection=None) -> None:
    frontend = PROJECT_ROOT / "bin/lan_bitable_template_portal/frontend"
    node = shutil.which("node")
    if not node:
        raise RuntimeError("缺少 Node.js，无法核验新旧导航与通告图片交互，已停止打包。")
    selected = []
    for name in FRONTEND_PREFLIGHT_SCRIPTS:
        script = frontend / "scripts" / name
        if not script.is_file():
            raise RuntimeError(f"缺少前端专项检查脚本 {name}，已停止打包。")
        if selection is not None and "frontend:" + name not in selection.selected:
            continue
        selected.append(script)

    # These two long checks use separate output folders and independent servers.
    parallel_names = {"check-legacy-module-entry.mjs", "check-pre-shift-edits.mjs"}
    parallel = [script for script in selected if script.name in parallel_names]
    if len(parallel) == 2 and PREFLIGHT_WORKERS > 1:
        log("两项独立的前端长检查并行执行。")
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(_run_preflight_check, [node, os.fspath(script)],
                                   cwd=frontend, check=True, timeout=300) for script in parallel]
            for future in as_completed(futures):
                future.result()
        selected = [script for script in selected if script not in parallel]
    for script in selected:
        _run_preflight_check([node, os.fspath(script)], cwd=frontend, check=True, timeout=300)


def _run_packaging_preflight_tests() -> None:
    packaging_preflight.run_with_stable_inputs(_run_packaging_preflight_tests_once, log=log)


def _run_packaging_preflight_tests_once() -> None:

    test_groups = [
        [ "bin.test_notice_identity_boundaries"],
        [ "bin.test_public_access", "bin.test_alarm_scan_admin_status", "bin.test_alarm_scan_public_integration", "bin.test_event_notice_web"],
        [ "bin.test_lighthouse_knowledge_stream_storage"],
        [
         "bin.test_robot_webhook",
         "bin.test_assistant_diagnostics", "bin.test_assistant_diagnostic_store", "bin.test_assistant_diagnostics_cloud",
         "bin.test_lighthouse_tool_readiness", "bin.test_lighthouse_engine_evaluation",
         "bin.test_feishu_delivery", "bin.test_feishu_message_lifecycle", "bin.test_feishu_topic_delegation", "bin.test_lighthouse_model_failover",
         "bin.test_feishu_answer_delivery", "bin.test_lighthouse_native_final_answer", "bin.test_lighthouse_model_completion", "bin.test_lighthouse_learning_participation", "bin.test_lighthouse_reply_resilience",
         "bin.test_lighthouse_task_context", "bin.test_lighthouse_business_semantics", "bin.test_lighthouse_model_routing", "bin.test_lighthouse_file_provenance", "bin.test_lighthouse_intelligence_evaluation",
         "bin.test_lighthouse_intelligence_replay", "bin.test_lighthouse_review_resilience", "bin.test_lighthouse_task_context_contract",
         "bin.test_lighthouse_connection_isolation", "bin.test_lighthouse_source_coverage",
         "bin.test_lighthouse_source_contracts",
         "bin.test_lighthouse_partial_claims",
         "bin.test_lighthouse_knowledge_automatic",
         "bin.test_lighthouse_knowledge_repair", "bin.test_lighthouse_knowledge_evidence",
         "bin.test_lighthouse_claim_review", "bin.test_lighthouse_answer_quality_replay",
         "bin.test_lighthouse_reviewer_reread", "bin.test_lighthouse_mixed_query",
         "bin.test_lighthouse_query_intent", "bin.test_lighthouse_task_model_quality",
         "bin.test_lighthouse_mixed_native_guard", "bin.test_lighthouse_live_evaluation",
         "bin.test_lighthouse_quality_integration",
         "bin.test_pre_shift_edits",
         "bin.test_lighthouse_quality_packaging",
         "bin.test_lighthouse_workspace", "bin.test_lighthouse_workspace_integration", "bin.test_lighthouse_research",
         "bin.test_lighthouse_sandbox", "bin.test_lighthouse_visual", "bin.test_lighthouse_media_bridge", "bin.test_lighthouse_voice",
         "bin.test_lighthouse_request_budget", "bin.test_lighthouse_model_policy", "bin.test_lighthouse_system_messages",
         "bin.test_lighthouse_live_concurrency", "bin.test_lighthouse_runtime_lanes", "bin.test_feishu_live_reply",
         "bin.test_feishu_app_migration",
         "bin.test_feishu_unified_settings",
         "bin.test_qt_settings_save_pipeline", "bin.test_feishu_manual_configuration", "bin.test_feishu_manual_packaging",
         "bin.test_feishu_cloud_auth",
         "bin.test_feishu_cached_auth",
         "bin.test_notice_connection",
         "bin.test_feishu_write_auth_isolation", "bin.test_feishu_cloud_token_guard",
         "bin.test_feishu_attachment_auth",
         "bin.test_feishu_directory_identity",
         "bin.test_feishu_identity_manifest", "bin.test_feishu_identity_documents",
         "bin.test_feishu_identity_migration", "bin.test_feishu_identity_delivery",
         "bin.test_feishu_identity_startup",
         "bin.test_feishu_current_recipients",
         "bin.test_learning_weekly_questions",
         "bin.test_learning_repeated_reminders",
         "bin.test_feishu_single_app_delivery", "bin.test_feishu_config_reload",
         "bin.test_lighthouse_shared_snapshot",
         "bin.test_admin_impersonation", "bin.test_admin_impersonation_notices",
         "bin.test_notice_memory_history", "bin.test_notice_memory_isolation", "bin.test_plan_convergence_recovery", "bin.test_plan_convergence_recipients", "bin.test_planned_notice_deadlines",
         "bin.test_learning_update_flow",
         "bin.test_document_library", "bin.test_document_library_remote", "bin.test_document_library_portal", "bin.test_document_library_knowledge", "bin.test_document_library_preview", "bin.test_document_library_sync", "bin.test_document_library_cache", "bin.test_document_library_maintenance", "bin.test_document_library_maintenance_permissions", "bin.test_document_library_resilience", "bin.test_knowledge_source_maintenance",
         "bin.test_learning_completion", "bin.test_learning_delivery_status", "bin.test_learning_shift_storage", "bin.test_learning_shift_cloud", "bin.test_learning_personnel_only", "bin.test_learning_sharing_materials", "bin.test_learning_question_import", "bin.test_learning_sharing_linked", "bin.test_learning_sharing_images", "bin.test_sharing_image_model", "bin.test_sharing_generation", "bin.test_sharing_question_repair_model", "bin.test_sharing_resilience", "bin.test_sharing_material_recovery",
         "bin.test_signature_management_performance",
         "bin.test_workspace_layouts",
         "bin.test_workspace_extension_access",
         "bin.test_public_health", "bin.test_public_certificate", "bin.test_public_links", "bin.test_public_frontend_delivery", "bin.test_frontend_resource_closure", "bin.test_signature_access", "bin.test_signature_temporary_access",
         "bin.test_pre_shift_schedule", "bin.test_pre_shift_extensions", "bin.test_pre_shift_photos", "bin.test_pre_shift_location_distribution", "bin.test_pre_shift_roster", "bin.test_pre_shift_recipients", "bin.test_pre_shift_delivery", "bin.test_learning_weekly_cards", "bin.test_learning_group_digest",
         "bin.test_pre_shift_checks", "bin.test_pre_shift_history", "bin.test_work_handover", "bin.test_risk_inspection", "bin.test_risk_inspection_delete", "bin.test_risk_inspection_system_fields", "bin.test_risk_inspection_final_push", "bin.test_risk_inspection_assignments", "bin.test_risk_inspection_task_access", "bin.test_risk_inspection_imports", "bin.test_risk_inspection_update_compatibility", "bin.test_account_bulk_modules", "bin.test_account_permission_overrides", "bin.test_module_access", "bin.test_lighthouse_notice_photos", "bin.test_feishu_notice_photos", "bin.test_notice_panel_photos", "bin.test_feishu_photo_attachment_recovery",
         "bin.test_learning", "bin.test_learning_engagement", "bin.test_learning_sharing", "bin.test_learning_shift_reminders", "bin.test_learning_roster_resolution", "bin.test_learning_personal", "bin.test_learning_routes", "bin.test_learning_cloud", "bin.test_learning_self_service", "bin.test_learning_scope_boundaries", "bin.test_learning_autonomous", "bin.test_learning_password_identity", "bin.test_personnel_password_login", "bin.test_personnel_source", "bin.test_account_management", "bin.test_account_categories", "bin.test_account_levels", "bin.test_work_order_dom_compatibility", "bin.test_portal_auth_persistence", "bin.test_portal_login_entry", "bin.test_portal_access_boundaries",
         "bin.test_lighthouse_assistant", "bin.test_lighthouse_account_models", "bin.test_lighthouse_widget", "bin.test_lighthouse_appearance", "bin.test_lighthouse_appearance_routes", "bin.test_lighthouse_icon_weather", "bin.test_lighthouse_pending", "bin.test_lighthouse_scope",
         "bin.test_lighthouse_stream", "bin.test_lighthouse_artifacts", "bin.test_lighthouse_fast_paths", "bin.test_lighthouse_notice_command_regression", "bin.test_notice_navigation_cache", "bin.test_lighthouse_workbench_shell", "bin.test_lighthouse_queries", "bin.test_lighthouse_api",
         "bin.test_lighthouse_question_intent", "bin.test_lighthouse_read_followups", "bin.test_lighthouse_source_recovery", "bin.test_lighthouse_query_reliability", "bin.test_lighthouse_repair_routing",
         "bin.test_lighthouse_notice_counts", "bin.test_lighthouse_native_task_progress", "bin.test_lighthouse_basics", "bin.test_lighthouse_read_urls", "bin.test_lighthouse_documents",
         "bin.test_lighthouse_gateway", "bin.test_lighthouse_openclaw", "bin.test_lighthouse_runtime", "bin.test_lighthouse_startup", "bin.test_lighthouse_startup_log", "bin.test_lighthouse_public", "bin.test_lighthouse_news", "bin.test_lighthouse_distribution", "bin.test_lighthouse_skills", "bin.test_lighthouse_module_skills", "bin.test_lighthouse_imported_skills", "bin.test_lighthouse_shared_skills", "bin.test_lighthouse_commands", "bin.test_lighthouse_skill_routes", "bin.test_lighthouse_extensions", "bin.test_mcp_packaging",
         "bin.test_lighthouse_document_tools",
         "bin.test_lighthouse_office_tools",
         "bin.test_lighthouse_general_tools", "bin.test_feishu_workpartner",
         "bin.test_lighthouse_agent", "bin.test_lighthouse_agent_boundaries", "bin.test_lighthouse_agent_workflows",
         "bin.test_lighthouse_guard_fields", "bin.test_lighthouse_guard_template_fields",
         "bin.test_lighthouse_mop_fields", "bin.test_lighthouse_mop_workflows", "bin.test_lighthouse_plan_workflows",
         "bin.test_lighthouse_plan_rule_editor", "bin.test_lighthouse_daily_water_workflows", "bin.test_lighthouse_upload_fields",
         "bin.test_lighthouse_notice_image_workflows", "bin.test_lighthouse_cabinet_text_workflows", "bin.test_lighthouse_cabinet_batch_actions",
         "bin.test_lighthouse_cabinet_edit_fields", "bin.test_lighthouse_cabinet_edit_workflows", "bin.test_lighthouse_cabinet_proof_workflows",
         "bin.test_lighthouse_interactive_intent", "bin.test_event_month_selection", "bin.test_lighthouse_reference_ids",
         "bin.test_lighthouse_business_matrix", "bin.test_lighthouse_reference_workflows",
         "bin.test_lighthouse_drill_configuration_fields", "bin.test_lighthouse_drill_configuration_workflows",
         "bin.test_drill_management", "bin.test_drill_untimed_steps", "bin.test_drill_recognition_recovery", "bin.test_drill_backend_integration", "bin.test_drill_signature_ink",
         "bin.test_lighthouse_creation_fields", "bin.test_lighthouse_creation_workflows", "bin.test_lighthouse_drill_upload",
         "bin.test_lighthouse_water_fields", "bin.test_lighthouse_water_workflows",
         "bin.test_lighthouse_download_links", "bin.test_lighthouse_download_workflows", "bin.test_lighthouse_query_pages", "bin.test_lighthouse_question_bank",
         "bin.test_lighthouse_question_materials", "bin.test_lighthouse_learning_identity", "bin.test_lighthouse_learning_bridge", "bin.test_lighthouse_work_order_queries",
         "bin.test_lighthouse_business_addresses", "bin.test_lighthouse_interactive_coverage",
         "bin.test_lighthouse_dynamic_endpoints",
         "bin.test_lighthouse_signature_usage_workflows", "bin.test_message_delivery", "bin.test_notice_alert_tags",
         "bin.test_lighthouse_plan_edit", "bin.test_lighthouse_secure_navigation", "bin.test_lighthouse_file_forms", "bin.test_lighthouse_repair_people", "bin.test_lighthouse_repair_relations", "bin.test_lighthouse_repair_catalog", "bin.test_lighthouse_repair_prefill", "bin.test_lighthouse_notice_fields", "bin.test_lighthouse_notice_workflows", "bin.test_lighthouse_notice_sop", "bin.test_lighthouse_notice_binding", "bin.test_lighthouse_notice_identity", "bin.test_lighthouse_notice_identity_workflows", "bin.test_lighthouse_event_transfer",
         "bin.test_planned_notices", "bin.test_notice_source_cycle_regressions", "bin.test_notice_delivery_source_recovery", "bin.test_notice_cycle_warnings", "bin.test_qt_notice_cycle_warnings", "bin.test_lighthouse_planned", "bin.test_lighthouse_planned_match",
                "bin.test_notice_panel", "bin.test_notice_panel_data", "bin.test_link_directory",
                "bin.test_feishu_assistant", "bin.test_feishu_assistant_topics", "bin.test_feishu_assistant_settings", "bin.test_feishu_assistant_forms", "bin.test_feishu_assistant_questions", "bin.test_feishu_notice_cards", "bin.test_feishu_assistant_files", "bin.test_feishu_conversation_isolation", "bin.test_lighthouse_unlimited", "bin.test_permission_review_cards",
                "bin.test_lighthouse_knowledge", "bin.test_lighthouse_knowledge_groups", "bin.test_lighthouse_knowledge_extract", "bin.test_lighthouse_knowledge_routes", "bin.test_lighthouse_knowledge_answer", "bin.test_lighthouse_knowledge_keyword",
                "bin.test_knowledge_document_formats", "bin.test_knowledge_document_summary", "bin.test_document_library_all_scopes",
                "bin.test_lighthouse_knowledge_local", "bin.test_lighthouse_knowledge_model", "bin.test_lighthouse_knowledge_faiss", "bin.test_lighthouse_knowledge_stream_upload", "bin.test_notice_end_progress",
                "bin.test_notice_paired_finalization", "bin.test_notice_undo_isolation", "bin.test_repair_followup_completion_time",
                "bin.test_assistant_tables", "bin.test_lighthouse_people_stats",
                "bin.test_assistant_shared_read", "bin.test_assistant_monthly", "bin.test_lighthouse_shared_privacy",
                "bin.test_business_dates", "bin.test_assistant_evidence",
                "bin.test_lighthouse_analytics", "bin.test_assistant_operations", "bin.test_assistant_relations", "bin.test_assistant_investigate", "bin.test_lighthouse_periods", "bin.test_lighthouse_insights",
         "bin.test_lighthouse_frontend_contracts", "bin.test_lighthouse_frontend_coverage"],
        [ "bin.test_openclaw_service", "bin.test_openclaw_service_client",
         "bin.test_openclaw_service_launcher", "bin.test_openclaw_service_store", "bin.test_openclaw_service_update",
         "bin.test_openclaw_backend_proxy", "bin.test_openclaw_packaging_imports",
         "bin.test_openclaw_gateway_log",
         "bin.test_openclaw_connection_pool", "bin.test_openclaw_plan_nonblocking",
         "bin.test_openclaw_plan_io", "bin.test_openclaw_early_exit",
         "bin.test_openclaw_portal_startup", "bin.test_openclaw_python_entry"],
        [ "bin.test_plan_convergence", "bin.test_plan_convergence_stability", "bin.test_plan_convergence_points_adapter", "bin.test_plan_convergence_notice_results", "bin.test_plan_convergence_send", "bin.test_plan_convergence_expiry", "bin.test_convergence_confirmation_flows"],
        [ "bin.test_submission_reliability",
         "bin.test_active_notice_model", "bin.test_qt_shell_backend_events", "bin.test_qt_event_delivery_ui",
         "bin.test_event_remote_atomicity", "bin.test_event_notice_priority", "bin.test_event_notice_priority_recovery", "bin.test_event_notice_completion_recovery", "bin.test_qt_event_delivery", "bin.test_notice_upload_reliability", "bin.test_notice_undo", "bin.test_notice_undo_fields", "bin.test_notice_undo_pairs",
         "bin.test_repair_snapshot_cache", "bin.test_repair_project_identity", "bin.test_repair_deleted_projection", "bin.test_event_repair_id_rule", "bin.test_process_lifetime"],
        [ "bin.test_critical_guard", "bin.test_assistant_schedules", "bin.test_assistant_schedule_claims",
         "bin.test_lighthouse_knowledge_followup", "bin.test_risk_inspection_reminders", "bin.test_learning_daily_report",
         "bin.test_polling_work_order_undo", "bin.test_change_notice_rich_text"],
        [ "bin.test_transport_safety", "bin.test_patch_mirror", "bin.test_release_readiness", "bin.test_dependency_bootstrap", "bin.test_feishu_credentials", "bin.test_cabinet_guest", "bin.test_logger_reentry", "bin.test_update_check_recovery", "bin.test_release_journal", "bin.test_release_journal_routes"],
        ["bin.test_packaging_preflight_selection", "bin.test_signature_usage_cards", "bin.test_feishu_card_lifetime",
         "bin.test_feishu_manual_packaging"],
        ["bin.test_dingtalk_inbox", "bin.test_dingtalk_deadlines", "bin.test_dingtalk_portable",
         "bin.test_dingtalk_notices", "bin.test_notice_timeline", "bin.test_usage_metrics",
         "bin.test_inventory_stocktake_portal", "bin.test_inventory_stocktake_packaging"],
        ["bin.test_notice_message_first", "bin.test_workbench_draft_scope",
         "bin.test_inspection_collection", "bin.test_daily_inspection_live_config",
         "bin.test_lighthouse_gateway_recovery"],
        ["bin.test_portal_payload_cache", "bin.test_lighthouse_scope_overview"],
    ]

    log("开始执行打包前自动测试。")
    test_python = str(_find_build_python() or sys.executable)
    log(f"测试解释器: {test_python}")

    dependency_started = time.monotonic()
    log("检查开始: 测试依赖安装状态")
    _ensure_packaging_preflight_dependencies(Path(test_python))
    log(f"测试依赖检查通过，耗时 {time.monotonic() - dependency_started:.1f} 秒")
    _cleanup_vue_dist_assets()
    import_started = time.monotonic()
    log("检查开始: 打包运行时实际导入")
    if not _verify_runtime_imports(Path(test_python), PROJECT_ROOT):
        raise RuntimeError(f"打包运行时导入失败，请检查上述依赖错误。解释器: {test_python}")
    log(f"打包运行时实际导入通过，耗时 {time.monotonic() - import_started:.1f} 秒")
    log("正在核对源码、检查清单和执行环境指纹。")
    try:
        before = packaging_preflight.snapshot(PROJECT_ROOT, test_python)
    except (OSError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError) as exc:
        # No trustworthy fingerprint means FULL with no new receipt.
        before = None
        log(f"指纹不可用 ({type(exc).__name__})，执行 FULL 且不更新缓存。")
    safety = ("safety:manifest", "safety:runtime-data", "safety:syntax", "safety:imports",
              "safety:readiness", "safety:notice-flow")
    frontend_checks = tuple("frontend:" + name for name in FRONTEND_PREFLIGHT_SCRIPTS)
    checks = (*safety, *frontend_checks, *(name for group in test_groups for name in group))
    selection = packaging_preflight.Selection(
        before, checks, BUILD_DIR / ".preflight-coverage.json",
        full=any(flag in sys.argv[1:] for flag in ("--preflight-test", "--full-preflight")),
    )
    selection.passed("safety:imports")
    for name in selection.checks:
        if name.startswith("bin.test_"):
            required = PROJECT_ROOT / (name.replace(".", "/") + ".py")
        elif name.startswith("frontend:"):
            required = PROJECT_ROOT / packaging_preflight.FRONTEND / "scripts" / name.split(":", 1)[1]
        else:
            continue
        if not required.is_file():
            raise RuntimeError(f"缺少预检文件 {required.relative_to(PROJECT_ROOT)}，已停止打包。")
    log(f"预检模式: {'FULL' if selection.full else 'LAYERED'}；{selection.reason}；"
        f"执行 {len(selection.selected)}/{len(selection.checks)} 项，其余复用完全匹配的通过记录。")

    def run_tests(names):
        selected = [name for name in names if name in selection.selected]
        if selected:
            _run_preflight_check([test_python, "-m", "unittest", *selected], cwd=PROJECT_ROOT, check=True)
            selection.passed(*selected)

    _run_preflight_check([test_python, '-c',
        "import json,sys;sys.path.insert(0,'bin');from public_access.config import SPEC;"
        "from openclaw_service.assistant.lighthouse_distribution import validate_spec;"
        "validate_spec(json.loads(SPEC.read_text(encoding='utf-8')),component='frpc');"
        "from public_access.provisioning import read_deployment;read_deployment()"],
        cwd=PROJECT_ROOT, check=True)
    selection.passed("safety:manifest")

    _assert_project_iterator_excludes_runtime_data()
    selection.passed("safety:runtime-data")

    py_targets = [
        PROJECT_ROOT / "bin" / "refactored_main.py",
        PROJECT_ROOT / "bin" / "frontend_assets.py",
        PROJECT_ROOT / "bin" / "clipflow_backend" / "main.py",
        PROJECT_ROOT / "bin" / "clipflow_backend" / "preflight.py",
        PROJECT_ROOT / "bin" / "clipflow_backend" / "process_controller.py",
        PROJECT_ROOT / "bin" / "clipflow_backend" / "runtime_helpers.py",
        PROJECT_ROOT / "bin" / "upload_event_module" / "services" / "process_lifetime.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "portal_service.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "account_management.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "account_impersonation.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "impersonation_context.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "account_policy.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "personnel_password_login.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "portal_auth.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_identity.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_identity_manifest.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_identity_documents.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_identity_migration.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "signature_print.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "signature_management.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "signature_access.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "repair_operations.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_reminders.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_assistant.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "feishu_assistant_settings.py",
        PROJECT_ROOT / "bin" / "upload_event_module" / "services" / "robot_webhook.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_cloud.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_shift_storage.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_personnel_storage.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_delivery_status.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "document_library_index.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_group_digest.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_sharing.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "learning_sharing_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "sharing_images.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "sharing_material_images.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "sharing_generation.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "sharing_sources.py",
        PROJECT_ROOT / "bin" / "openclaw_service" / "assistant" / "lighthouse_sharing.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_ai.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_sources.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_appearance.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_widget.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_pending.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_scope.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_model.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_notice_sop.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_notice_identity.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_water.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_downloads.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_queries.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "lighthouse_stream.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_gateway.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_runtime.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_startup_log.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_openclaw.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_public.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_distribution.py",
        PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_skills.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_compare.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_auth.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_browser_login.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_maintenance.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_rules.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_recipients.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "notice_recipients.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "notice_alert_tags.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "planned_notice_deadlines.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_notifications.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "plan_convergence_points.py",
        PROJECT_ROOT / "bin" / "test_submission_reliability.py",
        PROJECT_ROOT / "bin" / "test_notice_delivery_source_recovery.py",
        PROJECT_ROOT / "bin" / "upload_event_module" / "services" / "notice_cycle_warnings.py",
        PROJECT_ROOT / "bin" / "test_notice_cycle_warnings.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "critical_guard.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "risk_inspection.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "risk_inspection_templates.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "risk_inspection_cloud.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "risk_inspection_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "risk_inspection_imports.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "polling_work_orders.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "polling_work_order_relay.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "server.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "state_store.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "event_priority.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "workspace_layout_routes.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "cabinet_power_evidence.py",
        PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "cabinet_power_text.py",
        PROJECT_ROOT / "bin" / "test_critical_guard.py",
        PROJECT_ROOT / "bin" / "test_notice_identity_boundaries.py",
        PROJECT_ROOT / "bin" / "tools" / "notice_flow_smoke.py",
        PROJECT_ROOT / "bin" / "tools" / "release_readiness_check.py",
        PROJECT_ROOT / "bin" / "upload_event_module" / "ui" / "main_window_runtime.py",
        PROJECT_ROOT / "package_portable.py",
    ]

    # The Qt window is split across multiple mixin modules. Compile every UI
    # module so a syntax error in an indirectly imported file cannot ship in a
    # patch that passed preflight.
    py_targets.extend(
        sorted(
            (PROJECT_ROOT / "bin" / "upload_event_module" / "ui").rglob("*.py")
        )
    )
    py_targets.extend(sorted((PROJECT_ROOT / "bin/openclaw_service").rglob("*.py")))
    py_targets.append(PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_bridge.py")
    py_targets.extend(sorted((PROJECT_ROOT / "bin/lan_bitable_template_portal").glob("feishu_workpartner*.py")))
    py_targets.append(PROJECT_ROOT / "bin/lan_bitable_template_portal/lighthouse_icon_weather.py")
    py_targets.append(PROJECT_ROOT / "bin/lan_bitable_template_portal/workbench_calendar.py")
    py_targets.append(PROJECT_ROOT / "bin/lan_bitable_template_portal/work_item_notes.py")
    py_targets.append(PROJECT_ROOT / "bin/lan_bitable_template_portal/notice_memory_titles.py")
    py_targets.append(PROJECT_ROOT / "packaging_preflight.py")
    py_targets.extend(path for path in _iter_project_files(PROJECT_ROOT, exclude_venv=True) if path.suffix == ".py")
    py_targets.extend(PROJECT_ROOT / (name.replace(".", "/") + ".py")
                      for name in selection.checks if name.startswith("bin.test_"))
    py_targets = list(dict.fromkeys(py_targets))

    if py_targets:
        with tempfile.TemporaryDirectory(prefix="clipflow_pycompile_") as pycache_dir:
            manifest = Path(pycache_dir) / "sources.json"
            manifest.write_text(json.dumps([os.fspath(path) for path in py_targets]), encoding="utf-8")
            compile_script = "import json,pathlib,py_compile,sys\nfor index,source in enumerate(json.loads(pathlib.Path(sys.argv[2]).read_text(encoding='utf-8'))): py_compile.compile(source,cfile=str(pathlib.Path(sys.argv[1])/f'{index}.pyc'),doraise=True)"
            _run_preflight_check(
                [test_python, "-c", compile_script, pycache_dir, os.fspath(manifest)],
                cwd=PROJECT_ROOT,
                check=True,
            )

        log(f"Python 语法检查通过: {len(py_targets)} 个文件。")
    selection.passed("safety:syntax")

    log("Vue 生产页 JS 检查由发布就绪检查负责。")

    readiness_script = PROJECT_ROOT / "bin" / "tools" / "release_readiness_check.py"
    if readiness_script.exists():
        _run_preflight_check(
            [test_python, os.fspath(readiness_script)],
            cwd=PROJECT_ROOT,
            check=True,
        )
        log("发布就绪检查通过。")
        selection.passed("safety:readiness")
    else:
        raise RuntimeError("缺少发布就绪检查脚本，已中止打包。")

    notice_flow_smoke = PROJECT_ROOT / "bin" / "tools" / "notice_flow_smoke.py"
    if notice_flow_smoke.exists():
        _run_preflight_check(
            [test_python, os.fspath(notice_flow_smoke)],
            cwd=PROJECT_ROOT,
            check=True,
        )
        log("通告链路静态烟测通过。")
        selection.passed("safety:notice-flow")
    else:
        raise RuntimeError("缺少通告链路静态烟测脚本，已中止打包。")

    run_tests(test_groups[0])
    log("通告 ID 边界检查已核对（执行或复用通过记录）。")

    # Timing-sensitive checks retain their strict budgets outside CPU-heavy shards.
    run_tests(test_groups[1])
    run_tests(test_groups[2])
    run_tests(test_groups[3])
    log("画像学练与灯塔助手专项检查已核对（执行或复用通过记录）。")
    run_tests(test_groups[4])
    log("助手后台、统一启动、迁移、权限代理与更新专项检查已核对（执行或复用通过记录）。")

    run_tests(test_groups[5])
    log("计划收敛审查专项检查已核对（执行或复用通过记录）。")

    run_tests(test_groups[6])
    log("通告与维修可靠性、恢复及进程退出检查已核对（执行或复用通过记录）。")

    run_tests(test_groups[7])
    log("重保管理专项检查已核对（执行或复用通过记录）。")

    run_tests(test_groups[8])
    log("补丁传输与打包完整性检查已核对（执行或复用通过记录）。")
    for group in test_groups[9:]:
        run_tests(group)

    if selection.full:
        _run_frontend_notice_navigation_checks()
    else:
        _run_frontend_notice_navigation_checks(selection)
    selection.passed(*(name for name in frontend_checks if name in selection.selected))
    log("所选前端检查通过，其余检查已核对精确缓存。")

    log("正在复核预检期间文件及环境是否保持一致。")
    selection.finish(packaging_preflight.snapshot(PROJECT_ROOT, test_python) if before is not None else None)
    log("打包前自动测试完成。")


def _ensure_mcp_frontend_assets() -> None:
    frontend = PROJECT_ROOT / "bin/lan_bitable_template_portal/frontend"
    inputs = [frontend / "src/components/LighthouseTools.vue", frontend / "src/components/LighthouseSkills.vue"]
    if not all(path.is_file() for path in inputs):
        return
    inputs = [path for path in (frontend / 'src').rglob('*') if path.is_file()]
    if (frontend.parent / 'usage_pages.json').is_file():
        inputs.append(frontend.parent / 'usage_pages.json')  # Imported by both web builds.
    inputs += [path for path in (frontend / 'public').rglob('*') if path.is_file()]
    stocktake_ui = frontend / 'stocktake-ui'
    inputs += [p for folder in ('src', 'bundle') for p in (stocktake_ui / folder).rglob('*') if p.is_file()]
    inputs += [p for p in stocktake_ui.glob('*') if p.suffix in ('.mjs', '.json')]
    inputs += list((frontend / 'scripts').glob('workspace-*.mjs'))
    inputs += [frontend / 'scripts' / name for name in ('prune-dist-assets.mjs', 'build-stocktake.mjs')
               if (frontend / 'scripts' / name).is_file()]
    inputs += [path for path in frontend.iterdir() if path.is_file() and
               (path.name.startswith('vite.') or path.name in {'package.json', 'package-lock.json', 'index.html', 'assistant.html'})]
    entries = [frontend / 'dist/assistant.html', frontend / 'dist/index.html']
    if (frontend / 'src/usageHtml.ts').is_file():
        entries.append(frontend / 'dist/assets/usage-pages.js')
    if (frontend / 'src/workspace-v2').is_dir():
        entries.extend((frontend / 'dist/assets/workspace-v2/index.html', PROJECT_ROOT / V2_MANIFEST))
    newest = max(path.stat().st_mtime for path in inputs)
    current = all(entry.is_file() and entry.stat().st_mtime >= newest for entry in entries)
    if current:
        try:
            current = any("/api/assistant/extensions" in (PROJECT_ROOT / path).read_text(encoding="utf-8")
                          for path in referenced_assets(PROJECT_ROOT) if path.suffix == ".js")
        except (OSError, ValueError):
            current = False
    if current:
        return
    npm = shutil.which("npm.cmd" if os.name == "nt" else "npm")
    if not npm:
        raise RuntimeError("前端页面尚未完整构建，且未找到npm；请安装构建环境后重新打包，不能发布旧页面。")
    log("前端源码或资源有更新，正在构建完整新旧版前端资源。")
    build_env = dict(os.environ)
    build_env.pop("CLIPFLOW_WORKSPACE_BUILD_DIR", None)
    # A cold build compiles both frontend generations in one command.
    subprocess.run([npm, "run", "build"], cwd=frontend, env=build_env, check=True, timeout=900)


def _cleanup_vue_dist_assets() -> None:
    dist_dir = PROJECT_ROOT / "bin" / "lan_bitable_template_portal" / "frontend" / "dist"
    index_path = dist_dir / "index.html"
    assets_dir = dist_dir / "assets"
    if not index_path.exists() or not assets_dir.exists():
        return
    reachable = referenced_assets(PROJECT_ROOT)
    removed = 0
    for path in assets_dir.glob("*"):
        if not path.is_file():
            continue
        if path.relative_to(PROJECT_ROOT) in reachable:
            continue
        if path.suffix.lower() not in {".js", ".css"}:
            continue
        path.unlink()
        removed += 1
    if removed:
        log(f"已清理 Vue dist 未引用旧资源: {removed} 个。")


def _is_under_bin_build_or_dist(path: Path) -> bool:

    parts = path.parts

    for i, part in enumerate(parts[:-1]):

        if part != "bin":

            continue

        next_part = parts[i + 1]

        if next_part in {"build", "dist"}:

            return True

    return False





def _is_excluded(
    path: Path, *, root: Path = PROJECT_ROOT, exclude_venv: bool = False, relative_path: Path | None = None
) -> bool:

    try:
        relative_path = relative_path if relative_path is not None else path.resolve().relative_to(root.resolve())
        parts = set(relative_path.parts)
    except Exception:
        parts = set(path.parts)

    if _is_development_only_path(path, root, relative_path=relative_path):

        return True

    if _is_runtime_data_path(path, root, relative_path=relative_path):

        return True

    if parts & EXCLUDE_DIR_NAMES:

        return True

    if exclude_venv and ".venv" in parts:

        return True

    if "build_output" in parts:

        return True

    if path.name in EXCLUDE_FILES:

        return True

    if path.name.endswith((".pyc", ".pyo")):

        return True

    if _is_under_bin_build_or_dist(path):

        return True

    return False
def _iter_project_files(root: Path, *, exclude_venv: bool = False) -> list[Path]:
    files: list[Path] = []

    root = root.resolve()

    for dirpath, dirnames, filenames in os.walk(root):
        base = Path(dirpath)
        # Resolve each directory once, including junctions; ordinary files do
        # not need repeated Windows final-path lookups through every ancestor.
        rel_base = base.resolve().relative_to(root)
        kept_dirnames: list[str] = []
        for dirname in dirnames:
            child = base / dirname
            if rel_base == Path(".") and dirname in EXCLUDE_TOP_LEVEL:
                continue
            if dirname in EXCLUDE_DIR_NAMES:
                continue
            if exclude_venv and dirname == ".venv":
                continue
            if dirname == "build_output":
                continue
            relative = child.resolve().relative_to(root) if child.is_symlink() or child.is_junction() else rel_base / dirname
            if _is_development_only_path(child, root, relative_path=relative):
                continue
            if _is_runtime_data_path(child, root, relative_path=relative):
                continue
            if _is_under_bin_build_or_dist(child):
                continue
            kept_dirnames.append(dirname)
        dirnames[:] = kept_dirnames

        for filename in filenames:
            path = base / filename
            if filename in EXCLUDE_TOP_LEVEL and base == root:
                continue
            if path.suffix.lower() == ".zip" and base == root:
                continue
            relative = path.resolve().relative_to(root) if path.is_symlink() else rel_base / filename
            if _is_excluded(path, root=root, exclude_venv=exclude_venv, relative_path=relative):
                continue
            files.append(path)

    return files





def _include_frontend_generation(root: Path, patch_dir: Path) -> int:
    """Make an entry-changing patch independent of older frontend generations."""
    if not (patch_dir / FRONTEND_INDEX).is_file():
        return 0
    copied = 0
    for rel in referenced_assets(root):
        dest = patch_dir / rel
        if dest.is_file():
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(root / rel, dest)
        copied += 1
    referenced_assets(patch_dir)
    return copied





def _has_code_changes(baseline_dir: Path | None, *, exclude_venv: bool = True) -> bool:

    if not baseline_dir or not baseline_dir.exists():

        return True

    baseline_files: dict[Path, Path] = {}

    for path in _iter_project_files(baseline_dir, exclude_venv=exclude_venv):

        baseline_files[path.relative_to(baseline_dir)] = path



    current_files = _iter_project_files(PROJECT_ROOT, exclude_venv=exclude_venv)

    current_set = {p.relative_to(PROJECT_ROOT) for p in current_files}



    for src in current_files:

        rel = src.relative_to(PROJECT_ROOT)

        if rel.suffix.lower() != ".py":

            continue

        old = baseline_files.get(rel)

        if not old or not old.exists():

            return True

        try:

            if _hash_file(src) != _hash_file(old):

                return True

        except Exception:

            return True



    for rel in baseline_files.keys():

        if rel.suffix.lower() != ".py":

            continue

        if rel not in current_set:

            return True



    return False





def _has_ui_changes(baseline_dir: Path | None) -> bool:

    if not baseline_dir or not baseline_dir.exists():

        return True



    tracked_roots = (

        Path("bin") / "upload_event_module" / "ui",

        Path("bin") / "upload_event_module" / "web",

    )



    def _collect(root: Path) -> dict[Path, Path]:

        out: dict[Path, Path] = {}

        for rel_root in tracked_roots:

            base = root / rel_root

            if not base.exists():

                continue

            for path in base.rglob("*"):

                if path.is_file():

                    out[path.relative_to(root)] = path

        return out



    current_files = _collect(PROJECT_ROOT)

    baseline_files = _collect(baseline_dir)

    if not current_files and not baseline_files:

        return False



    all_paths = set(current_files.keys()) | set(baseline_files.keys())

    for rel in all_paths:

        current_path = current_files.get(rel)

        baseline_path = baseline_files.get(rel)

        if not current_path or not baseline_path:

            return True

        try:

            if _hash_file(current_path) != _hash_file(baseline_path):

                return True

        except Exception:

            return True

    return False





def _hash_file(path: Path) -> str:

    hasher = hashlib.sha256()

    with path.open("rb") as f:

        for chunk in iter(lambda: f.read(1024 * 1024), b""):

            hasher.update(chunk)

    return hasher.hexdigest()





def _patch_zip_names(directory: str) -> tuple[str, str]:
    return directory + ".zip", "patch_" + hashlib.sha256(directory.encode("utf-8")).hexdigest()[:12] + ".zip"


def _prune_published_patch(receipt: dict) -> None:
    # Only consider standard builds recorded after a successful publication.
    version = receipt["version"]
    if not re.fullmatch(r"ClipFlow_V\d+_\d{8}_\d{6}", version):
        return
    folder = BUILD_DIR / (version + "_patch_only")
    if receipt["name"] not in _patch_zip_names(folder.name):
        return
    archive = BUILD_DIR / receipt["name"]
    if archive.is_symlink() or not archive.is_file() or _hash_file(archive) != receipt["sha256"]:
        return
    if folder.exists():
        if not folder.is_dir() or folder.is_symlink() or os.path.isjunction(folder):
            return
        # Preserve user additions and local changes, including linked files.
        with zipfile.ZipFile(archive) as bundle:
            members = {info.filename: info for info in bundle.infolist()}
            for path in folder.rglob("*"):
                if path.is_symlink() or os.path.isjunction(path):
                    return
                if path.is_dir():
                    continue
                entry = members.pop(path.relative_to(BUILD_DIR).as_posix(), None)
                if entry is None or entry.file_size != path.stat().st_size:
                    return
                with bundle.open(entry) as source:
                    if hashlib.file_digest(source, "sha256").hexdigest() != _hash_file(path):
                        return
            if members:
                return
        shutil.rmtree(folder)
    archive.unlink()


def _remember_published_patch(manifest: dict) -> None:
    path = BUILD_DIR / ".verified-patches.json"
    try:
        current = {"version": manifest["target_version"], "name": manifest["zip_name"], "sha256": manifest["zip_sha256"]}
        history = [row for row in release_journal.read_json(path, []) if row["name"] != current["name"]]
        history.append(current)
        release_journal.write_json(path, history[-2:])
        for row in history[:-2]:
            if row["version"] not in {item["version"] for item in history[-2:]}:
                _prune_published_patch(row)
    except (OSError, ValueError, KeyError, TypeError, zipfile.BadZipFile) as exc:
        log(f"补丁已发布，旧构建暂未清理（{type(exc).__name__}）。")





def _compact_patch_zip(zip_path: Path) -> bool:
    original_size = zip_path.stat().st_size
    if original_size <= PATCH_RECOMPRESS_MIN_BYTES:
        return False
    compact_path = None
    try:
        with zipfile.ZipFile(zip_path) as source:
            if all(info.compress_type == zipfile.ZIP_LZMA for info in source.infolist()):
                return False
            with tempfile.NamedTemporaryFile(dir=zip_path.parent, prefix=".compact-", suffix=".zip", delete=False) as temporary:
                compact_path = Path(temporary.name)
            # Clients use Python zipfile, which already supports LZMA; keep every member and its path.
            with zipfile.ZipFile(compact_path, "w", compression=zipfile.ZIP_LZMA) as target:
                target.comment = source.comment
                for info in source.infolist():
                    member = copy(info)
                    member.compress_type = zipfile.ZIP_LZMA
                    with source.open(info) as reader, target.open(member, "w") as writer:
                        shutil.copyfileobj(reader, writer, 1024 * 1024)
            with zipfile.ZipFile(compact_path) as check:
                if check.testzip() is not None:
                    raise RuntimeError("高压缩补丁校验失败，原补丁已保留。")
            compact_size = compact_path.stat().st_size
            if compact_size >= original_size:
                return False
        compact_path.replace(zip_path)
        log(f"完整补丁高压缩完成: {original_size / 1024 ** 2:.2f} -> {compact_size / 1024 ** 2:.2f} MiB；未删减运行文件。")
        return True
    finally:
        if compact_path is not None:
            compact_path.unlink(missing_ok=True)


def _zip_patch_dir(patch_dir: Path, *, recompress: bool = True) -> Path:

    long_name, short_name = _patch_zip_names(patch_dir.name)
    zip_path = BUILD_DIR / long_name

    # Older clients extract below this layout. Reserve 64 characters for the install root.
    legacy_prefix = "x" * 64 + f"/bin/data/remote_patch/.extract_{zip_path.stem}/"
    members = [f"{patch_dir.name}/{src.relative_to(patch_dir).as_posix()}" for src in patch_dir.rglob("*") if src.is_file()]
    if any(len((legacy_prefix + member).encode("utf-16-le")) // 2 >= 260 for member in members):
        # Keep the archive's root/layout; shortening only its name also shortens old extract directories.
        zip_path = BUILD_DIR / short_name
        legacy_prefix = "x" * 64 + f"/bin/data/remote_patch/.extract_{zip_path.stem}/"
        log("补丁采用短文件名，避免旧版 Windows 更新器临时路径过长。")
    for member in members:
        if len((legacy_prefix + member).encode("utf-16-le")) // 2 >= 260:
            raise RuntimeError(f"补丁路径过长，旧版 Windows 更新器无法解压；请缩短产物文件名: {member}")

    with tempfile.NamedTemporaryFile(dir=BUILD_DIR, prefix=".packing-", suffix=".tmp", delete=False) as temporary:
        staged = Path(temporary.name)
    try:
        with zipfile.ZipFile(staged, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as zf:
            for member in members:
                zf.write(patch_dir.parent / member, arcname=member)
        with zipfile.ZipFile(staged) as zf:
            broken = zf.testzip()
        if broken:
            raise RuntimeError(f"补丁压缩包校验失败: {broken}")
        if recompress:
            _compact_patch_zip(staged)
        staged.replace(zip_path)
    finally:
        staged.unlink(missing_ok=True)
    return zip_path





def _write_latest_patch_manifest(

    patch_dir: Path,

    patch_zip: Path,

) -> tuple[Path, dict]:

    patch_meta_path = patch_dir / "bin" / "patch_meta.json"

    patch_meta = _read_build_meta(patch_meta_path)

    if not isinstance(patch_meta, dict):

        patch_meta = {}

    zip_sha256 = _hash_file(patch_zip)

    zip_size = patch_zip.stat().st_size

    manifest = {

        "version": patch_meta.get("target_version", patch_dir.name),

        "major_version": _safe_int(

            patch_meta.get("major_version"), DEFAULT_MAJOR_VERSION

        ),

        "target_version": patch_meta.get("target_version", patch_dir.name),

        "target_display_version": patch_meta.get("target_display_version", ""),

        "target_ui_version": patch_meta.get("target_ui_version", ""),

        "target_patch_version": _safe_int(patch_meta.get("target_patch_version"), 0),

        "base_patch_version": _safe_int(patch_meta.get("base_patch_version"), 0),

        "base_ui_version": patch_meta.get("base_ui_version", ""),

        "ui_changed": bool(patch_meta.get("ui_changed")),

        "restart_required": bool(patch_meta.get("restart_required")),

        "force_ui_update": bool(patch_meta.get("force_ui_update")),

        "min_version": patch_meta.get("min_version", ""),

        "required_packages": patch_meta.get("required_packages", []),

        "module_to_package": patch_meta.get("module_to_package", {}),

        "python_version": patch_meta.get("python_version", ""),

        "zip_name": patch_zip.name,

        "zip_sha256": zip_sha256,

        "zip_size": zip_size,

        "update_source": "feishu",

        "created_at": time.strftime("%Y-%m-%d %H:%M:%S"),

    }

    if patch_meta.get("release_journal_bundle"):
        manifest["release_journal_bundle"] = patch_meta["release_journal_bundle"]

    manifest_path = BUILD_DIR / "latest_patch.json"

    release_journal.write_json(manifest_path, manifest)

    return manifest_path, manifest





def _load_existing_patch() -> tuple[Path, Path, dict]:
    manifest_path = BUILD_DIR / "latest_patch.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or _safe_int(manifest.get("target_patch_version"), 0) <= 0:
        raise RuntimeError("本地补丁清单格式或补丁号无效。")
    if manifest.get("update_source") != "feishu":
        raise RuntimeError("现有补丁仍使用旧更新通道，请重新运行 package_portable.py 打包；不能仅重试上传旧 ZIP。")
    name = manifest.get("zip_name")
    patch_dir_name = f"{manifest.get('target_version', '')}_patch_only"
    valid_names = _patch_zip_names(patch_dir_name)
    if (not isinstance(name, str) or not name or name != Path(name).name
            or "\\" in name or name not in valid_names):
        raise RuntimeError("本地补丁清单的 ZIP 文件名无效。")
    patch_zip = BUILD_DIR / name
    if (not patch_zip.is_file()
            or patch_zip.stat().st_size != _safe_int(manifest.get("zip_size"), -1)
            or _hash_file(patch_zip) != str(manifest.get("zip_sha256", "")).lower()):
        raise RuntimeError("本地补丁 ZIP 与清单不一致，停止上传。")
    return patch_zip, manifest_path, manifest


def _assert_no_feishu_credentials_in_archive(patch_zip):
    with zipfile.ZipFile(patch_zip) as archive:
        if any(name.replace("\\", "/").split("/")[-1].casefold() in {"feishu_app_profile.json", "feishu_bootstrap.json"}
               for name in archive.namelist()):
            raise RuntimeError("该补丁仍包含飞书凭据下发文件，已停止上传；请重新运行 package_portable.py 打包，不要重试此旧 ZIP。")


def _publish_patch(patch_zip: Path, manifest_path: Path, manifest: dict) -> None:
    _assert_no_feishu_credentials_in_archive(patch_zip)
    if str(BIN_DIR) not in sys.path:
        sys.path.insert(0, str(BIN_DIR))
    from upload_event_module.services.patch_mirror import publish_patch, publish_manifest
    journal_content = release_journal.read_archive_bundle(patch_zip, manifest)
    journal = release_journal.BuildReleaseJournal(PROJECT_ROOT, BUILD_DIR) if journal_content is not None else None
    log("正在上传飞书补丁镜像并回读校验。")
    try:
        spec = publish_patch(patch_zip, manifest, BUILD_DIR / 'feishu_patch_upload_journal.json')
        updated = dict(manifest, feishu_patch=spec, update_source="feishu")
        updated.pop("zip_url", None)
        if journal is not None:
            updated["release_journal"] = journal.prepare_receipt(journal_content, updated)
        publish_manifest(updated)
    except Exception:
        log("飞书补丁上传、下载核验或发布清单确认未完成，暂不要通知用户更新。"
            "本地 ZIP 和上传进度已保留；可运行 package_portable.py --retry-upload 继续核验，"
            "无需重新打包，不会因重试重复创建已记录的飞书分片。")
        raise
    release_journal.write_json(manifest_path, updated)
    manifest.clear()
    manifest.update(updated)
    if journal is not None:
        journal.mark_published(journal_content, updated)
    _remember_published_patch(updated)
    log("飞书补丁上传、下载及发布清单回读核验通过；后续仅从飞书多维表检查和下载更新。")


def _prepare_dws():
    """Only the pinned, unmodified Windows asset (includes LICENSE/NOTICE)."""
    from bin.lan_bitable_template_portal import dingtalk_runtime as dws
    dest = PROJECT_ROOT / dws.ARCHIVE
    if not dws.checked(dest, dws.ZIP_SHA):
        local = (Path(os.environ.get("APPDATA") or Path.home() / "AppData/Roaming")
                 / "npm/node_modules/dingtalk-workspace-cli/assets" / dest.name)
        if dws.checked(local, dws.ZIP_SHA):
            payload = local.read_bytes()
        else:
            import tarfile
            import urllib.request
            log(f"正在获取钉钉连接器 Windows 版 {dws.VERSION}")
            url = f"https://registry.npmjs.org/dingtalk-workspace-cli/-/dingtalk-workspace-cli-{dws.VERSION}.tgz"
            with urllib.request.urlopen(url, timeout=90) as response, tarfile.open(fileobj=response, mode="r|gz") as tar:
                for entry in tar:
                    if entry.name == "package/assets/" + dest.name and entry.isfile() and entry.size < 40 * 1024**2:
                        payload = tar.extractfile(entry).read()
                        break
                else:
                    raise RuntimeError("未找到钉钉连接器 Windows 安装包。")
        dws.install(dest, payload, dws.ZIP_SHA)
    log(f"钉钉连接器 {dws.VERSION} 校验通过，将随灯塔更新。")


def _check_dws_output(output):
    if (PROJECT_ROOT / 'bin/lan_bitable_template_portal/dingtalk_connector.py').is_file():
        from bin.lan_bitable_template_portal import dingtalk_runtime as dws
        if not dws.checked(output / dws.ARCHIVE, dws.ZIP_SHA):
            raise RuntimeError("更新包缺少有效的钉钉连接器。")


def copy_project(dist_dir: Path, *, stocktake_history_seed: bytes | None = None,
                 alarm_scan_seed: bytes | None = None) -> None:

    if dist_dir.exists():

        shutil.rmtree(dist_dir)

    dist_dir.mkdir(parents=True, exist_ok=True)



    for item in PROJECT_ROOT.iterdir():

        if _is_runtime_data_path(item, PROJECT_ROOT):
            continue

        if item.name in EXCLUDE_TOP_LEVEL or _is_development_only_path(
            item, PROJECT_ROOT
        ):

            continue

        if item.is_file() and item.suffix.lower() == ".zip":

            continue



        target = dist_dir / item.name

        if item.is_dir():

            shutil.copytree(item, target, ignore=_ignore_names, dirs_exist_ok=True)

        else:

            shutil.copy2(item, target)

    if stocktake_history_seed is not None:
        (dist_dir / SEED_PATH).write_bytes(stocktake_history_seed)
    if alarm_scan_seed is not None:
        target = dist_dir / ALARM_SCAN_SEED_PATH
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(alarm_scan_seed)
    _include_assistant_skills(PROJECT_ROOT, dist_dir)
    _assert_no_runtime_data_in_output(dist_dir, "完整构建产物")
    _assert_no_development_files_in_output(dist_dir, "完整构建产物")
    _assert_stocktake_engine_in_output(dist_dir)
    _check_dws_output(dist_dir)





def find_latest_full_dist(exclude: Path | None = None) -> Path | None:

    if not BUILD_DIR.exists():

        return None

    candidates = [

        p

        for p in BUILD_DIR.iterdir()

        if p.is_dir() and p.name.startswith(f"{APP_NAME}_portable_")

    ]

    if exclude:

        candidates = [p for p in candidates if p.resolve() != exclude.resolve()]

    if not candidates:

        return None

    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)

    return candidates[0]





def find_base_dist(base_build_id: str) -> Path | None:

    if not base_build_id:

        return None

    direct = BUILD_DIR / base_build_id

    if direct.exists():

        return direct

    if not BUILD_DIR.exists():

        return None

    for candidate in BUILD_DIR.iterdir():

        if not candidate.is_dir():

            continue

        meta = _read_build_meta(candidate / "bin" / "build_meta.json")

        if isinstance(meta, dict) and meta.get("build_id") == base_build_id:

            return candidate

    return None





def _detect_base_build_id(default_build_id: str) -> str:

    """Auto-detect an existing base build id to avoid manual edits."""

    if not BUILD_DIR.exists():

        return default_build_id

    base_pattern = re.compile(rf"^{re.escape(APP_NAME)}_V\d+$", re.IGNORECASE)

    candidates: list[Path] = []

    for candidate in BUILD_DIR.iterdir():

        if candidate.is_dir() and base_pattern.match(candidate.name):

            candidates.append(candidate)

    if not candidates:

        return default_build_id

    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)

    return candidates[0].name





def _include_assistant_skills(root: Path, destination: Path) -> int:
    """Keep approved resources byte-identical without long extracted paths."""
    skills = root / IMPORTED_SKILLS_DIR.parent
    registry = skills / "workbuddy-registry.json"
    if not registry.is_file():
        return 0
    stamp = registry.stat()
    resources = _registered_skill_resources(str(registry.resolve()), stamp.st_mtime_ns, stamp.st_size)
    if not resources:
        return 0
    target = destination / IMPORTED_SKILLS_DIR.parent / "workbuddy.zip"
    target.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for relative in sorted(resources):
            source = skills / relative
            current = source
            while current != skills:
                if current.is_symlink() or current.is_junction():
                    raise RuntimeError("Approved skill resource contains an external link")
                current = current.parent
            if not source.resolve().is_relative_to(skills.resolve()) or not source.is_file():
                raise RuntimeError("Approved skill resource is missing")
            if source.stat().st_size > 512 * 1024:
                raise RuntimeError("Approved skill resource exceeds the reader limit")
            archive.write(source, relative)
    if target.stat().st_size > 20 * 1024 * 1024:
        raise RuntimeError("Approved skill bundle exceeds the reader limit")
    return len(resources)


def build_patch(

    dist_dir: Path,

    baseline_dir: Path | None,

    dist_name: str,

    *,

    exclude_venv: bool = True,

    baseline_meta_path: Path | None = None,

    venv_hash: str = "",

    base_venv_hash: str = "",

    include_venv: bool = False,

    major_version: int = DEFAULT_MAJOR_VERSION,

    base_patch_version: int = 0,

    target_patch_version: int = 1,

    target_display_version: str = "",

    base_ui_version: str = "",

    target_ui_version: str = "",

    ui_changed: bool = False,

    force_ui_update: bool = False,

    patch_min_version: str = "",

    required_packages: list[str] | None = None,

    module_to_package: dict[str, str] | None = None,

    python_version: str = "",

    release_journal_bundle: dict | None = None,
    stocktake_history_seed: bytes | None = None,
    alarm_scan_seed: bytes | None = None,
    stocktake_archive_source: dict | None = None,

) -> tuple[int, int, int]:

    patch_dir = BUILD_DIR / (dist_name + "_patch_only")

    if patch_dir.exists():

        shutil.rmtree(patch_dir)

    patch_dir.mkdir(parents=True, exist_ok=True)



    baseline_files: dict[Path, Path] = {}

    if baseline_dir and baseline_dir.exists():

        for path in _iter_project_files(baseline_dir, exclude_venv=exclude_venv):

            baseline_files[path.relative_to(baseline_dir)] = path



    changed = 0

    added = 0

    forced_py = 0

    public_restart = False

    current_files = _iter_project_files(PROJECT_ROOT, exclude_venv=exclude_venv)

    # Ship the complete runtime, even when this machine's baseline was updated.
    # The baseline is used only to identify retired files, never to omit files.
    for src in current_files:
        rel = src.relative_to(PROJECT_ROOT)
        if rel.is_relative_to(IMPORTED_SKILLS_DIR):
            continue
        if stocktake_archive_source and rel == Path("bin/inventory_stocktake_engine/engine-runtime-win64.zip"):
            continue
        if rel.parts[:2] == ("bin", "public_access") and rel.suffix in {".py", ".json"}:
            # A full patch may reach an older client than this machine's baseline.
            public_restart = True
        if rel.suffix.lower() == ".py":
            forced_py += 1
        if rel in baseline_files:
            changed += 1
        else:
            added += 1
        dest = patch_dir / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)



    release_seeds = {path: content for path, content in (
        (SEED_PATH, stocktake_history_seed), (ALARM_SCAN_SEED_PATH, alarm_scan_seed),
    ) if content is not None}
    for path, content in release_seeds.items():
        target = patch_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        if path in baseline_files:
            changed += 1
        else:
            added += 1
    if alarm_scan_seed is not None:
        public_restart = True
    bundled_frontend_assets = _include_frontend_generation(PROJECT_ROOT, patch_dir)
    if bundled_frontend_assets:
        log(f"已补齐当前前端资源: {bundled_frontend_assets} 个。")

    _include_assistant_skills(PROJECT_ROOT, patch_dir)
    if stocktake_archive_source:
        proof_path = patch_dir / "bin/inventory_stocktake_engine/runtime-bundle-proof.json"
        proof = _read_build_meta(proof_path)
        proof_path.write_text(json.dumps({**proof, "archive_source": stocktake_archive_source}, ensure_ascii=False), encoding="utf-8")
        log("盘点运行包与已发布版本一致，本补丁复用原运行包；缺失时从原飞书发布获取。")
    _assert_stocktake_engine_in_output(patch_dir, archive_source=stocktake_archive_source)
    _check_dws_output(patch_dir)

    deleted = 0

    deleted_paths: list[str] = []

    if baseline_files:

        current_set = {

            p.relative_to(PROJECT_ROOT)

            for p in current_files

        }

        current_set.update(release_seeds)
        for rel in baseline_files.keys():

            # Installed clients retain the previous entry's hashed resources.
            if rel not in current_set and rel != release_journal.BUNDLE_PATH and not is_frontend_asset(rel):

                if rel.parts[:2] == ("bin", "public_access") and rel.suffix in {".py", ".json"}:
                    public_restart = True

                deleted += 1

                deleted_paths.append(str(rel))


    # Cumulative patches must also retire entries added after the base release.
    for retired in ("启动程序openclaw.bat", "启动程序openclaw.py"):
        if retired not in deleted_paths:
            deleted_paths.append(retired)
            deleted += 1


    manifest = patch_dir / "patch_manifest.txt"

    with manifest.open("w", encoding="utf-8") as f:

        f.write("Patch Summary\n")

        f.write(f"Baseline: {baseline_dir or 'None'}\n")

        f.write(f"Added: {added}\n")

        f.write(f"Changed: {changed}\n")

        f.write(f"Deleted: {deleted}\n\n")

        f.write(f"ForcedPy: {forced_py}\n")

        f.write(f"UiChanged: {bool(ui_changed)}\n")

        f.write(f"ForceUiUpdate: {bool(force_ui_update)}\n")

        f.write(f"BaseUiVersion: {base_ui_version}\n")

        f.write(f"TargetUiVersion: {target_ui_version}\n\n")

        if deleted_paths:

            f.write("Deleted files (remove manually if needed):\n")

            for rel in deleted_paths:

                f.write(f"{rel}\n")



    base_build_id = ""

    if baseline_meta_path and baseline_meta_path.exists():

        base_meta = _read_build_meta(baseline_meta_path)

        if isinstance(base_meta, dict):

            base_build_id = base_meta.get("build_id", "") or ""

            if not base_venv_hash:

                base_venv_hash = base_meta.get("venv_hash", "") or ""

    elif baseline_dir:

        base_meta = _read_build_meta(baseline_dir / "bin" / "build_meta.json")

        if isinstance(base_meta, dict):

            base_build_id = base_meta.get("build_id", "") or ""

            if not base_venv_hash:

                base_venv_hash = base_meta.get("venv_hash", "") or ""

    if release_journal_bundle is not None:
        release_journal.write_json(patch_dir / release_journal.BUNDLE_PATH, release_journal_bundle)

    write_patch_meta(

        patch_dir,

        base_build_id=base_build_id,

        min_version=patch_min_version,

        target_build_id=dist_name,

        venv_hash=venv_hash,

        base_venv_hash=base_venv_hash,

        include_venv=include_venv,

        major_version=major_version,

        base_patch_version=base_patch_version,

        target_patch_version=target_patch_version,

        target_display_version=target_display_version,

        base_ui_version=base_ui_version,

        target_ui_version=target_ui_version,

        ui_changed=ui_changed,

        restart_required=public_restart,

        force_ui_update=force_ui_update,

        required_packages=required_packages,

        module_to_package=module_to_package,

        python_version=python_version,

    )



    return added, changed, deleted





def _ensure_feishu_identity_manifest(python_exe):
    log("正在校验账号归属清单；补丁不下发飞书凭据，应用 ID 和密钥由用户在 Qt 设置中保存。")
    subprocess.run([os.fspath(python_exe), "-c",
        "import sys;sys.path.insert(0,'bin');from lan_bitable_template_portal.feishu_identity_manifest import load_identity_manifest;load_identity_manifest()"],
        cwd=PROJECT_ROOT, check=True)


def _feishu_packaging_env():
    # Match the attachment downloader's direct TLS route for Feishu metadata
    # and authentication in this packaging child only.
    env = os.environ.copy()
    exclusions = [item.strip() for item in (env.get('no_proxy') or env.get('NO_PROXY') or '').split(',') if item.strip()]
    if '*' not in exclusions and 'open.feishu.cn' not in {item.lower() for item in exclusions}:
        exclusions.append('open.feishu.cn')
    env['no_proxy'] = env['NO_PROXY'] = ','.join(exclusions)
    return env


def _prepare_alarm_scan_seed(python_exe):
    with tempfile.TemporaryDirectory(prefix='clipflow-alarm-seed-') as temp:
        target = Path(temp) / ALARM_SCAN_SEED_PATH.name
        subprocess.run([str(python_exe), '-c',
            "import sys; from pathlib import Path; sys.path.insert(0,'bin'); "
            "from alarm_scan.bootstrap import prepare_release_seed; seed=prepare_release_seed(); "
            "Path(sys.argv[1]).write_bytes(seed) if seed is not None else None",
            str(target)], cwd=PROJECT_ROOT, env=_feishu_packaging_env(), check=True, timeout=60)
        return target.read_bytes() if target.is_file() else None


def _ensure_photo_location_distribution(python_exe, *, publish=True):
    if not publish:
        log('已跳过上传：不发布地点解析配置，保留已有下载清单。')
        return
    subprocess.run([str(python_exe), '-c',
        "import sys;sys.path.insert(0,'bin');from lan_bitable_template_portal.pre_shift_location_distribution import publish_location_config;publish_location_config()"],
        cwd=PROJECT_ROOT, env=_feishu_packaging_env(), check=True)
    log('地点解析配置已从飞书回读并校验；补丁仅携带下载清单，不包含地图 Key。')


def _ensure_lighthouse_distribution(python_exe):
    subprocess.run([str(python_exe), '-c',
        "import json,sys;sys.path.insert(0,'bin');from openclaw_service.assistant.lighthouse_distribution import validate_spec;from openclaw_service.assistant.lighthouse_knowledge_model import SPEC;validate_spec(json.loads(SPEC.read_text(encoding='utf-8')),component='knowledge_model')"],
        cwd=PROJECT_ROOT, check=True)
    log('知识库模型飞书下载清单校验通过（模型文件不进入补丁）。')
    spec = BIN_DIR / 'openclaw_service/assistant/openclaw/distribution.json'
    if spec.is_file():
        subprocess.run([str(python_exe), '-c',
            "import json,sys;sys.path.insert(0,'bin');from lan_bitable_template_portal.lighthouse_distribution import SPEC,validate_spec;validate_spec(json.loads(SPEC.read_text(encoding='utf-8')))"],
            cwd=PROJECT_ROOT, check=True)
        log('灯塔助手固定依赖镜像清单校验通过（运行目录不进入补丁）。')
        return
    runtime = BUILD_DIR / 'lighthouse_openclaw'
    subprocess.run([str(python_exe), str(BIN_DIR / 'tools/prepare_lighthouse_openclaw.py'), '--destination', str(runtime)],
        cwd=PROJECT_ROOT, check=True)
    subprocess.run([str(python_exe), str(BIN_DIR / 'tools/publish_lighthouse_runtime.py'), '--runtime', str(runtime),
        '--output', str(BUILD_DIR / 'lighthouse_dependencies'), '--publish'], cwd=PROJECT_ROOT, check=True)


@contextmanager
def _packaging_lock():
    BUILD_DIR.mkdir(parents=True, exist_ok=True)
    with (BUILD_DIR / ".package.lock").open("a+b") as handle:
        if not handle.tell():
            handle.write(b"0")
            handle.flush()
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            acquire = lambda: msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            release = lambda: msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            acquire = lambda: fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            release = lambda: fcntl.flock(handle, fcntl.LOCK_UN)
        try:
            acquire()
        except OSError as exc:
            raise RuntimeError("已有打包或发布任务正在运行，请勿同时启动多个打包程序；单次任务已启用并行测试。") from exc
        try:
            yield
        finally:
            handle.seek(0)
            release()


def _prepare_release_notes(args):
    journal = release_journal.BuildReleaseJournal(PROJECT_ROOT, BUILD_DIR)
    draft = journal.prepare_draft()
    if not AUTO_UPLOAD_FEISHU or args.skip_upload:
        return journal, draft
    if args.release_notes_file:
        value = release_journal.read_json(Path(args.release_notes_file))
        if not isinstance(value, dict):
            raise release_journal.ReleaseJournalError("更新事项文件格式无效。")
        draft = journal.save_draft(dict(draft, items=value.get("items")), confirmed=True)
    else:
        if "unittest" in sys.modules or os.environ.get("PYTEST_CURRENT_TEST"):
            raise release_journal.ReleaseJournalError("非交互打包须提供 --release-notes-file，未弹窗或发布。")
        if str(BIN_DIR) not in sys.path:
            sys.path.insert(0, str(BIN_DIR))
        from upload_event_module.ui.release_notes_dialog import review_release_notes
        draft = review_release_notes(journal, draft)
        if draft is None:
            raise release_journal.ReleaseJournalError("已保存更新草稿，本次打包已取消。")
    return journal, draft


def main() -> None:

    parser = argparse.ArgumentParser(

        description="Package ClipFlow into a portable folder.", allow_abbrev=False

    )

    parser.add_argument(

        "--name",

        default="",

        help="Output folder name. Defaults to ClipFlow_portable_YYYYmmdd_HHMMSS",

    )

    parser.add_argument(

        "--baseline",

        default="",

        help=(

            "Baseline folder to compare for patch_only. "

            "Defaults to latest build_output/ClipFlow_portable_*"

        ),

    )

    parser.add_argument(

        "--baseline-meta",

        default="",

        help=(

            "Path to a baseline build_meta.json (usually from the current online version). "

            "Used to infer patch/dependency/UI comparison baseline."

        ),

    )

    parser.add_argument(

        "--skip-watchdog",

        action="store_true",

        help="Legacy option: skip runtime dependency install.",

    )

    parser.add_argument(

        "--skip-runtime-deps",

        action="store_true",

        help="Skip installing runtime dependencies into portable venv.",

    )

    parser.add_argument(

        "--patch-include-venv",

        action="store_true",

        help="Force include .venv in patch_only (auto by default).",

    )

    parser.add_argument(
        "--include-stocktake-runtime", action="store_true",
        help="Include the stocktake runtime even when a byte-identical Feishu release can be reused.",
    )

    parser.add_argument(

        "--strict-min-version",

        action="store_true",

        help=(

            "Write patch_meta.min_version for strict baseline matching. "

            "Default is non-strict so users can apply the patch directly."

        ),

    )

    parser.add_argument(

        "--force-ui-update",

        action="store_true",

        help=(

            "Force this patch to be treated as a UI update. "

            "Client will perform restart-required update even if ui_version is unchanged."

        ),

    )

    parser.add_argument(

        "--preflight-test",

        action="store_true",

        help="Run FULL packaging preflight checks and exit without building (never reuse passes).",

    )
    parser.add_argument(
        "--full-preflight", action="store_true",
        help="Opt in to FULL preflight tests before building and publishing (tests are off by default).",
    )
    parser.add_argument(

        "--skip-preflight",

        action="store_true",

        help="Compatibility flag: normal packaging already skips preflight tests.",

    )
    parser.add_argument(

        "--skip-upload", "--skip-gitee-upload", dest="skip_upload",

        action="store_true",

        help="Build patch locally without publishing to Feishu (--skip-gitee-upload is a legacy alias).",

    )
    parser.add_argument(
        "--retry-upload", action="store_true",
        help="Upload and verify the existing build_output/latest_patch.json and ZIP without rebuilding.",
    )
    parser.add_argument("--release-notes-file", default="", help="Reviewed JSON items for noninteractive packaging.")

    args = parser.parse_args()
    if args.skip_preflight and (args.preflight_test or args.full_preflight):
        parser.error("--skip-preflight cannot be combined with an explicit FULL preflight")
    if args.retry_upload and (args.preflight_test or args.full_preflight):
        parser.error("--retry-upload cannot be combined with an explicit FULL preflight")

    if args.retry_upload:
        if args.skip_upload:
            parser.error("--retry-upload cannot be combined with --skip-upload")
        patch_zip, manifest_path, manifest = _load_existing_patch()
        log(f"重试上传现有补丁: {patch_zip.name}")
        _publish_patch(
            patch_zip, manifest_path, manifest,
        )
        major_version = _safe_int(manifest.get("major_version"), DEFAULT_MAJOR_VERSION)
        _advance_local_patch_sequence(
            _patch_sequence_key(BASE_VERSION_ID, major_version),
            target_patch_version=_safe_int(manifest["target_patch_version"], 0),
            target_display_version=str(manifest.get("target_display_version", "")),
            major_version=major_version, base_build_id=BASE_VERSION_ID,
        )
        log("现有补丁上传并核验完成。")
        return

    _ensure_mcp_frontend_assets()
    _ensure_feishu_identity_manifest(_find_build_python() or sys.executable)

    if args.preflight_test:

        _run_packaging_preflight_tests()

        return

    # Normal releases build and publish without invoking the development suites.
    # Explicit preflight modes remain available for separately requested checks.
    if args.full_preflight:
        _run_packaging_preflight_tests()
    else:
        log("直接打包模式：不运行自动测试；保留前端构建、运行依赖及补丁上传回读校验。")

    try:
        journal, release_draft = _prepare_release_notes(args)
    except release_journal.ReleaseJournalError as exc:
        raise SystemExit(str(exc)) from None



    timestamp = time.strftime("%Y%m%d_%H%M%S")

    current_ui_version = _compute_ui_version(PROJECT_ROOT)

    base_build_id = _detect_base_build_id(BASE_VERSION_ID)

    BUILD_DIR.mkdir(parents=True, exist_ok=True)

    build_python = _find_build_python()

    skip_runtime_deps = bool(args.skip_watchdog or args.skip_runtime_deps)

    if build_python:

        log(f"使用打包解释器: {build_python}")

    if build_python and not skip_runtime_deps:

        log(f"正在校验并补齐打包解释器依赖: {build_python}")

        ensure_runtime_dependencies(build_python)

        if not _verify_runtime_imports(build_python, PROJECT_ROOT):

            raise RuntimeError("源码目录导入冒烟检查失败。")

        log("源码目录导入冒烟检查通过。")

    elif not build_python:

        log("未找到可用的打包解释器，跳过运行时依赖安装。")

    _prepare_dws()
    _ensure_lighthouse_distribution(build_python or sys.executable)
    _ensure_photo_location_distribution(build_python or sys.executable, publish=not args.skip_upload)

    if str(BIN_DIR) not in sys.path:
        sys.path.insert(0, str(BIN_DIR))
    stocktake_history_seed = prepare_release_seed()
    if stocktake_history_seed is not None:
        log("已核验全景停写快照，将封装正式灯塔专用的加密盘点历史。")
    alarm_scan_seed = _prepare_alarm_scan_seed(build_python or sys.executable)
    if alarm_scan_seed is not None:
        log("已核验并封装正式灯塔的加密扫码配置。")

    current_venv_hash = ""

    if build_python:

        current_venv_hash = _get_venv_hash(build_python)

        if current_venv_hash:

            log("已识别当前运行时依赖哈希。")

        else:

            log("识别当前运行时依赖哈希失败。")



    base_dist_dir = find_base_dist(base_build_id)

    if base_dist_dir is None:

        dist_name = base_build_id

        dist_dir = BUILD_DIR / dist_name

        major_version = _extract_major_version(dist_name)

        log(f"未找到基线版本，正在创建基础构建: {dist_name}")

        if dist_dir.exists():

            shutil.rmtree(dist_dir)

        copy_project(dist_dir, stocktake_history_seed=stocktake_history_seed, alarm_scan_seed=alarm_scan_seed)

        if not skip_runtime_deps:

            if build_python:

                log(

                    f"正在使用打包解释器执行基础构建导入冒烟检查: {build_python}"

                )

                if not _verify_runtime_imports(build_python, dist_dir):

                    raise RuntimeError("基础构建导入冒烟检查失败。")

                log("基础构建导入冒烟检查通过。")

            else:

                raise RuntimeError("基础构建导入冒烟检查缺少可用的打包解释器。")

        write_build_meta(

            dist_dir,

            dist_name,

            venv_hash=current_venv_hash,

            major_version=major_version,

            patch_version=0,

            display_version=_build_display_version(major_version, 0, timestamp[:8]),

            ui_version=current_ui_version,

        )

        base_dist_dir = dist_dir

        log("基础构建已创建。")

        log("继续：基于新创建的基础构建生成补丁包。")

    dist_name = args.name or format_dist_name(timestamp, base_build_id)

    dist_dir = BUILD_DIR / dist_name



    log("当前为仅补丁模式：跳过完整构建输出。")



    if base_dist_dir is None:

        baseline_dir = None

    else:

        baseline_dir = base_dist_dir

    baseline_missing_runtime: list[str] = []

    if baseline_dir:

        log(f"正在基于基线版本生成累积补丁: {baseline_dir.name}")

    else:

        log("未找到基线版本，本次补丁将包含全部文件。")

    if args.baseline_meta:

        baseline_meta_path = Path(args.baseline_meta)

    elif baseline_dir:

        baseline_meta_path = baseline_dir / "bin" / "build_meta.json"

    else:

        baseline_meta_path = None

    baseline_build_meta: dict = {}

    base_venv_hash = ""

    if baseline_meta_path and baseline_meta_path.exists():

        baseline_build_meta = _read_build_meta(baseline_meta_path)

        if isinstance(baseline_build_meta, dict):

            base_venv_hash = baseline_build_meta.get("venv_hash", "") or ""

    elif baseline_dir:

        baseline_build_meta = _read_build_meta(baseline_dir / "bin" / "build_meta.json")

        if isinstance(baseline_build_meta, dict):

            base_venv_hash = baseline_build_meta.get("venv_hash", "") or ""



    major_version = _extract_major_version(base_build_id)

    base_patch_version = 0

    base_ui_version = ""

    if isinstance(baseline_build_meta, dict):

        major_version = _safe_int(

            baseline_build_meta.get("major_version"),

            _extract_major_version(base_build_id),

        )

        base_patch_version = _safe_int(

            baseline_build_meta.get("patch_version"),

            0,

        )

        base_ui_version = (baseline_build_meta.get("ui_version") or "").strip()

    patch_sequence_key = _patch_sequence_key(base_build_id, major_version)

    baseline_patch_version = base_patch_version

    base_patch_version = _resolve_base_patch_version(
        patch_sequence_key,
        baseline_patch_version=baseline_patch_version,
    )

    if base_patch_version > baseline_patch_version:

        log(
            "使用本地补丁序列状态: "
            f"{baseline_patch_version} -> {base_patch_version}"
        )

    target_patch_version = base_patch_version + 1

    target_display_version = _build_display_version(

        major_version,

        target_patch_version,

        timestamp[:8],

    )

    if base_venv_hash:

        log("已从基线元数据识别运行时依赖哈希。")

    force_ui_update = bool(DEFAULT_FORCE_UI_UPDATE or args.force_ui_update)
    # Forced restarts do not need a second scan before build_patch compares files.
    code_changed = False if force_ui_update else _has_code_changes(baseline_dir, exclude_venv=True)

    if not force_ui_update and not code_changed:

        log("相对基线未检测到 .py 代码变化。")

    deps_changed = False

    if current_venv_hash and base_venv_hash:

        deps_changed = current_venv_hash != base_venv_hash

    elif current_venv_hash and baseline_dir and not base_venv_hash:

        log("基线运行时依赖哈希不可用，按依赖已变化处理。")

        deps_changed = True

    if baseline_missing_runtime:

        deps_changed = True

    include_venv = args.patch_include_venv

    if deps_changed and not include_venv:

        log(

            "补丁模式：依赖已变化，但不包含 .venv 运行时目录（由用户侧自动安装依赖）。"

        )

    if include_venv:

        log("补丁将包含 .venv 运行时目录（--patch-include-venv）。")

    else:

        log("补丁将排除 .venv 运行时目录。")

    # Python code is loaded by the running Qt/backend processes, so every code
    # patch must restart even when the visible UI assets did not change.
    ui_changed = bool(force_ui_update or code_changed)

    if force_ui_update:

        log("已启用强制界面更新，本次补丁需要重启程序。")

    else:

        log("未启用强制界面更新；根据代码变化决定是否重启程序。")

    if ui_changed:

        log("检测到界面版本变化，本次补丁需要重启程序。")

    patch_min_version = ""

    if args.strict_min_version and isinstance(baseline_build_meta, dict):

        patch_min_version = (baseline_build_meta.get("build_id") or "").strip()

        if patch_min_version:

            log(f"已启用严格最小版本限制: {patch_min_version}")

    if not patch_min_version:

        log(

            "当前为非严格补丁模式：min_version 为空（适合手动分发补丁）。"

        )

    log("本次包含全部运行文件，不依赖用户已安装的补丁版本；保留用户数据与配置。")
    stocktake_archive_source = (
        _published_stocktake_archive_source()
        if AUTO_UPLOAD_FEISHU and not args.skip_upload and not args.include_stocktake_runtime else None
    )
    added, changed, deleted = build_patch(

        dist_dir,

        baseline_dir,

        dist_name,
        stocktake_history_seed=stocktake_history_seed,
        alarm_scan_seed=alarm_scan_seed,

        exclude_venv=not include_venv,

        baseline_meta_path=baseline_meta_path,

        venv_hash=current_venv_hash,

        base_venv_hash=base_venv_hash,

        include_venv=include_venv,

        major_version=major_version,

        base_patch_version=base_patch_version,

        target_patch_version=target_patch_version,

        target_display_version=target_display_version,

        base_ui_version=base_ui_version,

        target_ui_version=current_ui_version,

        ui_changed=ui_changed,

        force_ui_update=force_ui_update,

        patch_min_version=patch_min_version,

        required_packages=[

            pkg

            for pkg in dict.fromkeys(

                [

                    RUNTIME_MODULE_TO_PACKAGE[m]

                    for m in RUNTIME_PACKAGE_INSTALL_ORDER

                    if m in RUNTIME_MODULE_TO_PACKAGE

                ]

            )

        ],

        module_to_package=RUNTIME_MODULE_TO_PACKAGE,

        python_version=f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",

        release_journal_bundle=journal.bundle(release_draft, dist_name, target_patch_version,
                                              publish=bool(AUTO_UPLOAD_FEISHU and not args.skip_upload)),
        stocktake_archive_source=stocktake_archive_source,

    )

    log(f"补丁构建完成。新增={added}，变更={changed}，删除={deleted}")



    patch_dir = BUILD_DIR / (dist_name + "_patch_only")

    _assert_no_runtime_data_in_output(patch_dir, "补丁产物")
    _assert_no_development_files_in_output(patch_dir, "补丁产物")

    patch_zip = _zip_patch_dir(patch_dir, recompress=not stocktake_archive_source)

    log(f"补丁压缩包已生成: {patch_zip.name}")

    latest_manifest_path, latest_manifest = _write_latest_patch_manifest(

        patch_dir,

        patch_zip,

    )

    log(f"最新补丁清单已生成: {latest_manifest_path.name}")

    log(

        "补丁元数据摘要: "

        f"目标版本={latest_manifest.get('target_version')} "

        f"补丁号={latest_manifest.get('target_patch_version')} "

        f"界面变化={latest_manifest.get('ui_changed')}"

    )



    if AUTO_UPLOAD_FEISHU and not args.skip_upload:
        _publish_patch(
            patch_zip, latest_manifest_path, latest_manifest,
        )

    else:
        reason = "--skip-upload" if args.skip_upload else "AUTO_UPLOAD_FEISHU=False"
        log(f"已跳过飞书补丁发布（{reason}），本地补丁已保留。")

    if _advance_local_patch_sequence(
        patch_sequence_key,
        target_patch_version=target_patch_version,
        target_display_version=target_display_version,
        major_version=major_version,
        base_build_id=base_build_id,
    ):
        log(
            "本地补丁序列已推进到 "
            f"{target_patch_version}。"
        )

    log("打包完成。")




if __name__ == "__main__":
    with _packaging_lock():
        main()

