"""Machine-local scan settings; app credentials remain owned by Qt settings."""
import json
import re
import uuid
from pathlib import Path


class ConfigurationError(ValueError):
    def __init__(self, code, message, signing_key_configured=None):
        super().__init__(message)
        self.code = code
        self.signing_key_configured = signing_key_configured


def data_dir():
    from upload_event_module.utils import get_data_file_path
    return Path(get_data_file_path('alarm_scan'))


def _valid_key(key, protected):
    return isinstance(key, str) and (32 <= len(key) <= 256 if protected else bool(key.strip()))


def validate(value):
    chat = value.get('FEISHU_CHAT_ID', '')
    key = value.get('SCAN_RELAY_SIGNING_KEY', '')
    key_configured = _valid_key(key, protected=True)
    if not isinstance(chat, str) or not re.fullmatch(r'oc_[A-Za-z0-9_]+', chat):
        raise ConfigurationError('config_invalid_chat', '事件测试群标识无效。', key_configured)
    if not key_configured:
        raise ConfigurationError('config_invalid_key', '二维码签名密钥长度无效。', False)
    return {'enabled': True, 'FEISHU_CHAT_ID': chat, 'SCAN_RELAY_SIGNING_KEY': key}


def install(value, destination=None):
    clean = validate(value)
    path = Path(destination) if destination else data_dir() / 'config.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        raise ValueError('已有扫码配置，未覆盖。请先核对并备份原配置。')
    _write_protected(path, clean, replace=False)
    return path


def _write_protected(path, value, *, replace):
    from openclaw_service.assistant.lighthouse_ai import protect_key

    try:
        protected = protect_key(json.dumps(value))
    except Exception:
        raise OSError('无法使用当前 Windows 账号保护扫码配置。') from None
    temp = path.with_name('.config-' + uuid.uuid4().hex + '.tmp')
    try:
        temp.write_text(json.dumps({'version': 1, 'protected': protected}), encoding='utf-8')
        if replace:
            temp.replace(path)
        else:
            # Windows rename fails if a concurrent installation already created the target.
            temp.rename(path)
    finally:
        temp.unlink(missing_ok=True)


def _read_value(path):
    try:
        value = json.loads(Path(path).read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        raise ConfigurationError('config_missing', '未找到扫码配置。', False) from None
    except (OSError, ValueError):
        raise ConfigurationError('config_read_failed', '扫码配置无法读取或格式有误。') from None
    protected = isinstance(value, dict) and 'protected' in value
    if protected:
        try:
            from openclaw_service.assistant.lighthouse_ai import unprotect_key
            value = json.loads(unprotect_key(value['protected']))
        except Exception:
            raise ConfigurationError('config_decrypt_failed', '扫码配置无法解密。') from None
    if not isinstance(value, dict):
        raise ConfigurationError('config_read_failed', '扫码配置格式有误。')
    return value, protected


def replace_signing_key(path, key):
    if not _valid_key(key, protected=True) or not key.isprintable() or key != key.strip():
        raise ConfigurationError('config_invalid_key', '请输入 32–256 个可见字符，首尾不能有空格。')
    value, protected = _read_value(path)
    if value.get('enabled') is not True:
        raise ConfigurationError('config_disabled', '扫码中转当前未启用。')
    if protected and value.get('SCAN_RELAY_SIGNING_KEY') == key:
        return
    value['SCAN_RELAY_SIGNING_KEY'] = key
    validate(value)
    _write_protected(path, value, replace=True)


def read(path):
    value, protected = _read_value(path)
    key = value.get('SCAN_RELAY_SIGNING_KEY')
    key_configured = _valid_key(key, protected)
    if value.get('enabled') is not True:
        raise ConfigurationError('config_disabled', '扫码模块未启用。', key_configured)
    if protected:
        return validate(value)
    # Older printed QR codes can use keys shorter than today's installation minimum.
    chat = value.get('FEISHU_CHAT_ID')
    if not isinstance(chat, str) or not chat.startswith('oc_') or chat != chat.strip():
        raise ConfigurationError('config_invalid_chat', '事件测试群标识无效。', key_configured)
    if not key_configured:
        raise ConfigurationError('config_invalid_key', '二维码签名密钥无效。', False)
    return {'enabled': True, 'FEISHU_CHAT_ID': chat, 'SCAN_RELAY_SIGNING_KEY': key}


def qt_credentials():
    from upload_event_module.config import config
    return config.refresh_credentials()


def read_feishu_send_enabled(path):
    try:
        value = json.loads(path.read_text(encoding='utf-8-sig'))
    except FileNotFoundError:
        return True  # Preserve sending on installations predating the switch.
    except (OSError, ValueError):
        return None
    enabled = value.get('feishu_send_enabled') if isinstance(value, dict) else None
    return enabled if type(enabled) is bool else None


def write_feishu_send_enabled(path, enabled):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name('.feishu-send-' + uuid.uuid4().hex + '.tmp')
    try:
        temp.write_text(json.dumps({'feishu_send_enabled': enabled}) + '\n', encoding='utf-8')
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)

