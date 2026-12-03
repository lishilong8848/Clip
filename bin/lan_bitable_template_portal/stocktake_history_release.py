"""Seal the frozen Panorama ledger for the designated Lighthouse server."""

import hashlib
from pathlib import Path
import secrets
import zlib

HISTORY_BYTES = 28856826
HISTORY_SHA256 = "c39c505cfa681c8cf712468913038a10ece1268671c46d72b846ff91f11401d6"
SEED_PATH = Path("bin/lan_bitable_template_portal/stocktake-history-bootstrap.enc")
MAGIC = b"ClipFlow stocktake history\x01"


def private_handoff():
    return (Path.home() / ".nantong-private" / "stocktake-handoffs"
            / ("stocktake-" + HISTORY_SHA256[:16]) / "inventory-stocktake-ledger.json")


def verify_frozen_history(content):
    if len(content) != HISTORY_BYTES or hashlib.sha256(content).hexdigest() != HISTORY_SHA256:
        raise ValueError("文件与全景停写时核验的盘点快照不一致")


def deployment_credentials(*, require_local):
    from public_access.provisioning import local_host, read_deployment

    profile, _ = read_deployment()
    host = profile["deployment_host"]
    if require_local and not local_host(host):
        return None
    from upload_event_module.config import config
    from upload_event_module.services.feishu_app_migration import TARGET_APP_ID

    app, secret = config.refresh_credentials()
    if app != TARGET_APP_ID or not secret:
        raise ValueError("盘点快照需要当前灯塔飞书应用的有效配置")
    return host, app, secret


def _cipher(secret, salt):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF

    key = HKDF(algorithm=hashes.SHA256(), length=32, salt=salt, info=MAGIC).derive(secret.encode())
    return AESGCM(key)


def _context(host, app):
    return MAGIC + b"\0".join((host.encode(), app.encode(), HISTORY_SHA256.encode()))


def seal_history(content, host, app, secret):
    verify_frozen_history(content)
    salt, nonce = secrets.token_bytes(16), secrets.token_bytes(12)
    return MAGIC + salt + nonce + _cipher(secret, salt).encrypt(nonce, zlib.compress(content), _context(host, app))


def open_history(seed, host, app, secret):
    from cryptography.exceptions import InvalidTag

    header = len(MAGIC)
    if not seed.startswith(MAGIC) or not header + 44 < len(seed) <= HISTORY_BYTES + 128:
        raise ValueError("盘点历史加密交接文件格式无效")
    salt, nonce = seed[header:header + 16], seed[header + 16:header + 28]
    try:
        compressed = _cipher(secret, salt).decrypt(nonce, seed[header + 28:], _context(host, app))
        unpack = zlib.decompressobj()
        content = unpack.decompress(compressed, HISTORY_BYTES + 1)
        if not unpack.eof or unpack.unused_data:
            raise ValueError("盘点历史快照压缩内容不完整")
    except (InvalidTag, zlib.error):
        raise ValueError("盘点历史快照无法在当前灯塔实例验证") from None
    verify_frozen_history(content)
    return content


def prepare_release_seed():
    source = private_handoff()
    try:
        with source.open("rb") as ledger:
            content = ledger.read(HISTORY_BYTES + 1)
    except FileNotFoundError:
        return None
    credentials = deployment_credentials(require_local=False)
    seed = seal_history(content, *credentials)
    if open_history(seed, *credentials) != content:
        raise ValueError("盘点历史加密交接回读不一致")
    return seed


def read_release_seed(source):
    credentials = deployment_credentials(require_local=True)
    if credentials is not None:
        with source.open("rb") as handle:
            return open_history(handle.read(HISTORY_BYTES + 129), *credentials)
    return None
