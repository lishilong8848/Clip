"""Pinned Windows distribution. Never distribute DWS account folders."""
import hashlib
import os
from pathlib import Path
import tempfile
import threading
import zipfile

VERSION = '1.0.71'
ARCHIVE = Path('bin/dingtalk_runtime/dws-windows-amd64.zip')
ZIP_SHA = '8d9e0f00d7f58104bbf523bde55fa3517086b1396ce3412d4a6b86ddb895bd56'
EXE_SHA = 'f17a137893e2544b8a80eba54d2193b4956fadfb1741d909e98d529c78145b6a'
ROOT = Path(__file__).resolve().parents[2]
_lock = threading.Lock()
_ready = None


def checked(path, expected):
    if not path.is_file():
        return False
    digest = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest() == expected


def install(path, payload, expected):
    if hashlib.sha256(payload).hexdigest() != expected:
        raise ValueError('钉钉连接器校验失败，请重新获取更新包。')
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
        try:
            f.write(payload)
            f.close()
            try:
                os.replace(temp, path)
            except PermissionError:
                if not checked(path, expected):
                    raise
        finally:
            f.close()
            temp.unlink(missing_ok=True)


def executable():
    global _ready
    folder = Path(os.environ.get('LOCALAPPDATA') or Path.home() / 'AppData/Local')
    target = folder / 'ClipFlow/dws-runtime-cache' / EXE_SHA[:16] / 'dws.exe'
    archive = ROOT / ARCHIVE

    def stamp():
        s = target.stat()
        return target, s.st_ino, s.st_size, s.st_mtime_ns

    with _lock:
        if target.is_file() and _ready == stamp():
            return target
        if not checked(target, EXE_SHA):
            if not checked(archive, ZIP_SHA):
                raise ValueError('钉钉连接器缺失或损坏，请重新下载灯塔更新包。')
            with zipfile.ZipFile(archive) as z:
                install(target, z.read('dws.exe'), EXE_SHA)
        _ready = stamp()
        return target
