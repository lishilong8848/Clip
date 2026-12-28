"""Server-only key agreement for the two existing HTTPS origins."""
import asyncio
import os
import re
import ssl
import time

import httpx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

ORIGIN = "https://www.sm.sjhl.online:3001"
PEER_URL = ORIGIN + "/api/lighthouse/peer-key"
KEY_PATH = "/api/personal-todos/peer-key"
HOST = "https://dt.sjhl.online:18443"


def transient_read_error(exc):
    """Eligible for a single new read, never a replay of a business write."""
    if isinstance(exc, httpx.HTTPStatusError):
        return (exc.response.status_code in (502, 503, 504)
                and "retry-after" not in exc.response.headers)
    return (isinstance(exc, (httpx.NetworkError, httpx.TimeoutException, httpx.RemoteProtocolError))
            and not isinstance(exc.__cause__, ssl.SSLError))


async def panorama_tls_context():
    # Loading the same CA bundle per poll blocks the portal event loop on Windows.
    # Only the trust context is reusable. Clients, sessions and signatures stay per request.
    from upload_event_module.services.http_client import verified_tls_context
    return await asyncio.to_thread(verified_tls_context, trust_env=False)


def signing_key():
    value = os.environ.get("LIGHTHOUSE_PANORAMA_TODO_KEY", "").strip()
    return bytes.fromhex(value) if re.fullmatch("[a-f0-9]{64}", value) else None


def automatic(controller):
    public = getattr(controller, "_public_access", None)
    return (not os.environ.get("LIGHTHOUSE_PANORAMA_TODO_KEY", "").strip()
            and getattr(getattr(public, "settings", None), "origin", "").rstrip("/") == HOST)


class PeerKey:
    def __init__(self):
        self._private = X25519PrivateKey.generate()
        self.public = self._private.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw)
        self._cached = None
        self._expires = self._retry = 0
        self._lock = asyncio.Lock()

    async def get(self, old=None):
        async with self._lock:
            now = time.monotonic()
            if self._cached and self._expires > now and (old != self._cached or now < self._retry):
                return self._cached
            if now < self._retry:
                raise ValueError
            self._retry = now + 5
            # One shared retry inside the lock. A single connection reset
            # should not fail all callers during the five-second cooldown.
            async with httpx.AsyncClient(verify=await panorama_tls_context(), trust_env=False, follow_redirects=False, timeout=1.8) as client:
                for attempt in range(2):
                    try:
                        reply = await client.get(PEER_URL, headers={"Cache-Control": "no-store"})
                        reply.raise_for_status()
                        break
                    except httpx.HTTPError as exc:
                        if attempt or not transient_read_error(exc):
                            raise
                        await asyncio.sleep(.15)
                data = reply.json()
            peer = data.get("publicKey") if isinstance(data, dict) else None
            if not isinstance(peer, str) or not re.fullmatch("[0-9a-f]{64}", peer):
                raise ValueError
            raw = bytes.fromhex(peer)
            secret = self._private.exchange(X25519PublicKey.from_public_bytes(raw))
            self._cached = HKDF(algorithm=hashes.SHA256(), length=32, salt=self.public+raw,
                                info=b"lighthouse-panorama/personal-todos/1").derive(secret)
            self._expires = now + 300
            if old is None:
                self._retry = 0
            return self._cached
