"""Carry the existing scan settings to the designated Lighthouse host."""
import hashlib
import json
import os
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory

from . import configuration


SEED_NAME = 'alarm-scan-bootstrap.enc'
SEED_PATH = Path('bin/alarm_scan') / SEED_NAME
MAGIC = b'ClipFlow alarm scan configuration\x01'
MAX_SEED_BYTES = 4096


def _cipher(token, salt):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    if len(token) < 32:
        raise ValueError('扫码配置加密要求受控公网凭据。')
    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=salt, info=MAGIC).derive(token.encode())
    return AESGCM(key)


def _context(profile):
    return MAGIC + profile['deployment_host'].encode() + b'\0' + profile['credential']['sha256'].encode()


def seal(settings, profile, token):
    content = json.dumps(configuration.validate(settings), separators=(',', ':')).encode()
    salt, nonce = secrets.token_bytes(16), secrets.token_bytes(12)
    return MAGIC + salt + nonce + _cipher(token, salt).encrypt(nonce, content, _context(profile))


def open_seed(seed, profile, token):
    from cryptography.exceptions import InvalidTag

    start = len(MAGIC)
    if not seed.startswith(MAGIC) or not start + 44 < len(seed) <= MAX_SEED_BYTES:
        raise ValueError('扫码配置交接文件格式无效。')
    salt, nonce = seed[start:start + 16], seed[start + 16:start + 28]
    try:
        clear = _cipher(token, salt).decrypt(nonce, seed[start + 28:], _context(profile))
    except InvalidTag:
        raise ValueError('扫码配置与当前公网部署不匹配。') from None
    return configuration.validate(json.loads(clear))


def _deployment_token(profile):
    from public_access.config import CONFIG, DATA, Settings
    from public_access.provisioning import decode_credential
    from openclaw_service.assistant.lighthouse_ai import unprotect_key

    try:
        settings = Settings.read(CONFIG)
        content = json.dumps({
            'format': 1, 'deployment_host': profile['deployment_host'],
            'settings': {**profile['settings'], 'token': settings.token},
        }, ensure_ascii=False, sort_keys=True).encode()
        if hashlib.sha256(content).hexdigest() == profile['credential']['sha256']:
            return decode_credential(content, profile).token
    except (ValueError, OSError):
        pass

    try:
        with (DATA / 'deployment-credential.json').open('rb') as handle:
            saved = json.loads(handle.read(32769))
        if saved.get('sha256') == profile['credential']['sha256']:
            return decode_credential(unprotect_key(saved['protected']).encode(), profile).token
    except Exception:
        # The optional DPAPI cache belongs to the Windows user that started the tunnel.
        pass

    from openclaw_service.assistant.lighthouse_distribution import FeishuRuntimeMirror
    from openclaw_service.protocol import protect_state_directory

    with TemporaryDirectory(prefix='clipflow-alarm-profile-') as temp:
        folder = Path(temp)
        protect_state_directory(folder)
        target = folder / 'profile.json'
        mirror = FeishuRuntimeMirror(timeout=8)
        try:
            mirror.download_part(profile['credential']['parts'][0], target)
            return decode_credential(target.read_bytes(), profile).token
        finally:
            mirror.close()


def prepare_release_seed():
    source = configuration.data_dir() / 'config.json'
    try:
        settings = configuration.read(source)
    except configuration.ConfigurationError as exc:
        if exc.code in {'config_missing', 'config_disabled'}:
            return None
        raise
    from public_access.provisioning import read_deployment

    profile, _ = read_deployment()
    token = _deployment_token(profile)
    seed = seal(settings, profile, token)
    if open_seed(seed, profile, token) != settings:
        raise ValueError('扫码配置交接回读不一致。')
    return seed


def restore_missing_config(path, *, seed_path=Path(__file__).with_name(SEED_NAME)):
    from public_access.provisioning import local_host, read_deployment

    if os.environ.get('CLIPFLOW_BACKEND_MOCK_EXTERNAL') == '1' or path.exists() or not seed_path.is_file():
        return
    try:
        profile, _ = read_deployment()
        if not local_host(profile['deployment_host']):
            return
        with seed_path.open('rb') as handle:
            seed = handle.read(MAX_SEED_BYTES + 1)
        settings = open_seed(seed, profile, _deployment_token(profile))
        configuration.install(settings, destination=path)
    except Exception:
        if not path.exists():
            raise configuration.ConfigurationError(
                'config_bootstrap_failed', '无法从更新包恢复扫码配置，请核对正式机公网部署凭据。', False,
            ) from None
