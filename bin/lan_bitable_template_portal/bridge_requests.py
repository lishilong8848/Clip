"""Bound request sizes before decoding bridge or browser payloads."""
from urllib.parse import urlsplit


async def read_limited(request, maximum):
    content = bytearray()
    async for part in request.stream():
        if len(content) + len(part) > maximum:
            raise ValueError('请求内容过长。')
        content.extend(part)
    return bytes(content)


def same_origin(request):
    source = urlsplit(request.headers.get('origin') or request.headers.get('referer') or '')
    return ((source.scheme, source.netloc.lower()) == (request.url.scheme, request.url.netloc.lower())
            and request.headers.get('sec-fetch-site') != 'cross-site')
