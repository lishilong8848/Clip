import asyncio
import gzip

from starlette.datastructures import Headers, MutableHeaders
from starlette.middleware.gzip import GZipMiddleware


# These representations already contain compressed data. SVG, CSV, JSON and
# other text stay on the usual negotiated response path.
COMPRESSED_TYPES = {
    "image/jpeg", "image/png", "image/webp", "image/gif", "image/avif",
    "application/zip", "application/gzip", "font/woff", "font/woff2",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}
OFFLOAD_JSON_BYTES = 128 * 1024


def encoding_qualities(header: str) -> dict[str, float]:
    preferences = {}
    for part in header.lower().split(","):
        value, _, params = part.strip().partition(";")
        try:
            quality = float(params.strip().removeprefix("q=")) if params else 1.0
        except ValueError:
            continue
        if 0 <= quality <= 1:
            preferences[value.strip()] = quality
    return preferences


class PortalGZipMiddleware(GZipMiddleware):
    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        accept = Headers(scope=scope).get("accept-encoding", "")
        accepts_gzip = encoding_qualities(accept).get("gzip", 0) > 0
        if not accepts_gzip:
            return await self.app(scope, receive, send)

        async def route_response(scope, receive, gzip_send):
            destination = gzip_send
            pending_json = None

            async def send_message(message):
                nonlocal destination, pending_json
                if message["type"] == "http.response.start":
                    headers = Headers(raw=message.get("headers", []))
                    media = headers.get("content-type", "").partition(";")[0].strip().lower()
                    if (message["status"] == 206 or "content-range" in headers or media == "text/event-stream"
                            or media in COMPRESSED_TYPES):
                        destination = send
                    elif (media == "application/json" and "content-length" in headers
                          and "content-encoding" not in headers):
                        pending_json = (message, headers["content-length"])
                        return
                elif pending_json is not None:
                    start, declared = pending_json
                    pending_json = None
                    body = message.get("body", b"")
                    # Ordinary JSON responses can arrive as one full chunk plus an empty
                    # terminator from BaseHTTPMiddleware. Keep true streams incremental.
                    if (message["type"] == "http.response.body" and len(body) >= max(self.minimum_size, OFFLOAD_JSON_BYTES)
                            and declared == str(len(body))):
                        packed = await asyncio.to_thread(gzip.compress, body, compresslevel=self.compresslevel, mtime=0)
                        headers = MutableHeaders(raw=list(start["headers"]))
                        headers["content-encoding"] = "gzip"
                        headers["content-length"] = str(len(packed))
                        headers.add_vary_header("Accept-Encoding")
                        start = {**start, "headers": headers.raw}
                        message = {**message, "body": packed}
                        destination = send
                    await destination(start)
                await destination(message)

            await self.app(scope, receive, send_message)

        await GZipMiddleware(route_response, self.minimum_size, self.compresslevel)(scope, receive, send)
