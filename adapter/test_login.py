import io
import json
import os
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from unittest.mock import patch
from urllib.parse import parse_qs

from login import application


class LoginTest(unittest.TestCase):
    seen: list = []
    result = (200, b'')
    @classmethod
    def setUpClass(cls):
        class Upstream(BaseHTTPRequestHandler):
            def do_POST(self):
                cls.seen.append((self.path, parse_qs(self.rfile.read(
                    int(self.headers['Content-Length'])).decode())))
                status, body = cls.result
                self.send_response(status)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass

        cls.server = HTTPServer(('127.0.0.1', 0), Upstream)
        thread = Thread(target=cls.server.serve_forever, daemon=True)
        thread.start()
        cls.addClassCleanup(cls.server.server_close)
        cls.addClassCleanup(thread.join)
        cls.addClassCleanup(cls.server.shutdown)

    def setUp(self):
        self.seen.clear()
        type(self).result = (200, b'{"accessToken":"test","tokenTtl":123,"globalAdmin":true}')
        p = patch.dict(os.environ, NACOS_BASE_URL=f'http://127.0.0.1:{self.server.server_port}/nacos')
        p.start()
        self.addCleanup(p.stop)

    def call(self, body=b'username=demo&password=a%26b', **fields):
        env = {'PATH_INFO': '/v3/auth/login', 'REQUEST_METHOD': 'POST',
               'CONTENT_TYPE': 'application/x-www-form-urlencoded', 'CONTENT_LENGTH': str(len(body)),
               'wsgi.input': io.BytesIO(body), **fields}
        headers = []
        payload = json.loads(b''.join(application(env, lambda *args: headers.extend(args))))
        self.assertIn(('Cache-Control', 'no-store'), headers[1])
        return int(headers[0][:3]), payload

    def test_success(self):
        self.assertEqual(self.call(), (200, {'data': {'accessToken': 'test', 'tokenTtl': 123}}))
        self.assertEqual(self.seen, [('/nacos/v3/auth/user/login',
                                             {'username': ['demo'], 'password': ['a&b']})])

    def test_bad_input_not_forwarded(self):
        for body in (b'', b'username=user', b'username=user&password=', b'username=a&username=b'):
            self.assertEqual(self.call(body)[0], 400)
        self.assertEqual(self.call(QUERY_STRING='password=bad')[0], 400)
        self.assertEqual(self.call(REQUEST_METHOD='GET')[0], 405)
        self.assertEqual(self.seen, [])

    def test_fail_closed(self):
        for status, body, expected in [(403, b'secret detail', 401), (302, b'', 503),
                                       (500, b'', 503), (200, b'invalid', 503),
                                       (200, b'{"accessToken":"test","tokenTtl":false}', 503)]:
            with self.subTest(status=status, body=body):
                type(self).result = status, body
                code, payload = self.call()
                self.assertEqual(code, expected)
                self.assertNotIn('data', payload)
                self.assertNotIn('secret', str(payload))
