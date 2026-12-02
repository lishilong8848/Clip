import gzip
import threading
import unittest
from unittest.mock import patch

from clipflow_backend.http_compression import PortalGZipMiddleware


class PortalCompressionTests(unittest.IsolatedAsyncioTestCase):
    async def response(self, media, parts, *, status=200, headers=(), accept=b'gzip'):
        async def app(scope, receive, send):
            await send({'type': 'http.response.start', 'status': status, 'headers': [
                (b'content-type', media.encode()), *headers]})
            for index, part in enumerate(parts):
                await send({'type': 'http.response.body', 'body': part, 'more_body': index + 1 < len(parts)})

        messages = []
        async def collect(message):
            messages.append(message)
        await PortalGZipMiddleware(app, minimum_size=1024, compresslevel=5)(
            {'type': 'http', 'headers': [(b'accept-encoding', accept)]}, None, collect)
        return dict(messages[0]['headers']), [m['body'] for m in messages[1:]]

    async def test_photos_xlsx_and_events_keep_original_chunks(self):
        parts = [b'x' * 4096, b'end']
        for media in ('image/jpeg', 'image/png', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', 'text/event-stream; charset=UTF-8'):
            with self.subTest(media=media):
                headers, body = await self.response(media, parts)
                self.assertNotIn(b'content-encoding', headers)
                self.assertEqual(body, parts)

    async def test_identity_partial_and_existing_encoding(self):
        data = b'abc' * 1500
        headers, body = await self.response('application/json', [data], accept=b'identity')
        self.assertNotIn(b'content-encoding', headers)
        self.assertEqual(body, [data])
        headers, body = await self.response('application/json', [data], status=206,
            headers=[(b'content-range', b'bytes 0-4499/8000'), (b'content-length', b'4500')])
        self.assertEqual(headers[b'content-length'], b'4500')
        self.assertNotIn(b'content-encoding', headers)
        self.assertEqual(body, [data])
        encoded = gzip.compress(data)
        headers, body = await self.response('application/json', [encoded], headers=[(b'content-encoding', b'gzip')])
        self.assertEqual(body, [encoded])

    async def test_json_and_svg_still_use_negotiated_compression(self):
        for media in ('application/json', 'image/svg+xml'):
            headers, parts = await self.response(media, [b'a'*2048, b'b'*2048])
            self.assertEqual(headers[b'content-encoding'], b'gzip')
            self.assertIn(b'Accept-Encoding', headers[b'vary'])
            self.assertEqual(gzip.decompress(b''.join(parts)), b'a'*2048+b'b'*2048)

    async def test_complete_large_json_does_not_compress_on_the_event_loop(self):
        body = b'x' * 300_000
        headers = [(b'content-length', str(len(body)).encode()), (b'vary', b'Origin')]
        main_thread = threading.get_ident()
        compress = gzip.compress
        workers = []
        def record_thread(data, **kwargs):
            workers.append(threading.get_ident())
            return compress(data, **kwargs)
        with patch('clipflow_backend.http_compression.gzip.compress', side_effect=record_thread):
            for parts in ([body], [body, b'']):
                result, chunks = await self.response('application/json', parts, headers=headers)
                self.assertEqual(gzip.decompress(b''.join(chunks)), body)
                self.assertEqual(int(result[b'content-length']), sum(map(len, chunks)))
                self.assertEqual(result[b'vary'], b'Origin, Accept-Encoding')
            _, partial = await self.response('application/json', [body[:22], body[22:]], headers=headers)
            self.assertEqual(gzip.decompress(b''.join(partial)), body)
        self.assertEqual(len(workers), 2)
        self.assertNotIn(main_thread, workers)
