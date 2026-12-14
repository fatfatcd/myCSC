"""WSGI contract tests with a local Nacos HTTP peer and an enabled account."""

import base64
import json
import os
import secrets
import time
import unittest
from threading import Thread
from unittest.mock import patch
from urllib.parse import parse_qs

import jwt
from werkzeug.serving import WSGIRequestHandler, make_server
from werkzeug.test import Client
from werkzeug.wrappers import Request, Response

from adapter.admin import application


class Quiet(WSGIRequestHandler):
    def log(self, *args: str, **kwargs: str) -> None:
        """Keep request metadata out of the test output."""


class InstanceTest(unittest.TestCase):
    path = '/instance?tenant=demo&category=machine.virtual&configId=vm003'
    content = '{"configId":"vm003","category":"machine.virtual","port":{"type":"port","value":"443"}}'
    digest = '12ab' * 8

    def setUp(self) -> None:
        self.calls: list[Request] = []
        self.results: list[tuple[int, str]] = []

        @Request.application
        def upstream(request: Request) -> Response:
            request.get_data()
            self.calls.append(request)
            status, body = self.results.pop(0) if self.results else (500, '')
            return Response(body, status, mimetype='application/json')

        server = make_server('127.0.0.1', 0, upstream, request_handler=Quiet)
        thread = Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        secret = secrets.token_bytes(48)
        env = patch.dict(os.environ, CSC_PG_DSN='test', CSC_MANAGED_TENANTS='demo',
                         NACOS_BASE_URL=f'http://127.0.0.1:{server.server_port}/nacos',
                         CSC_NACOS_TOKEN_SECRET=base64.b64encode(secret).decode())
        env.start()
        self.addCleanup(env.stop)
        db = patch('adapter.admin.psycopg.connect')
        self.account = db.start().return_value.__enter__.return_value.execute.return_value
        self.account.fetchone.return_value = (1,)
        self.addCleanup(db.stop)
        token = jwt.encode({'sub': 'operator', 'exp': int(time.time()) + 300}, secret, algorithm='HS384')
        self.headers = {'Authorization': 'Bearer ' + token}
        self.client = Client(application)

    def test_authentication_and_scope(self) -> None:
        for method in ('GET', 'POST', 'PUT', 'DELETE'):
            self.assertEqual(self.client.open(self.path, method=method).status_code, 401)
        self.assertEqual(self.client.patch(self.path, headers=self.headers).status_code, 405)
        self.assertEqual(self.client.get(self.path.replace('demo', 'other'), headers=self.headers).status_code, 403)
        self.account.fetchone.return_value = None
        self.assertEqual(self.client.get(self.path, headers=self.headers).status_code, 403)
        self.assertFalse(self.calls)

    def test_history_requires_enabled_caller_and_correct_method(self) -> None:
        self.account.fetchone.return_value = None
        for path, method in [('history', 'GET'), ('diff', 'GET'), ('rollback', 'POST')]:
            route = '/instance/' + path
            with self.subTest(path=path):
                self.assertEqual(self.client.open(route, method=method).status_code, 401)
                self.assertEqual(self.client.delete(route, headers=self.headers).status_code, 405)
                self.assertEqual(self.client.open(route, method=method, headers=self.headers).status_code, 403)
        self.assertFalse(self.calls)

    def test_discovery_distinguishes_expired_login_from_filtered_access(self) -> None:
        self.account.__iter__.return_value = [('machine.virtual',)]
        for status, body in [(401, ''), (200, '{"code":401}'), (403, ''), (200, '{"code":403}')]:
            self.results.append((status, body))
            response = self.client.get('/instances?tenant=demo&selector=machine.virtual', headers=self.headers)
            with self.subTest(status=status, body=body):
                if status == 401 or '401' in body:
                    self.assertEqual(response.status_code, 401)
                else:
                    self.assertEqual(response.json['data']['items'], [])

    def test_incomplete_discovery_is_not_authoritative(self) -> None:
        self.account.__iter__.return_value = [('machine.virtual',)]
        for page in [{}, {'pageItems': [], 'pagesAvailable': 2}, {'pageItems': [{}], 'pagesAvailable': 1}]:
            with self.subTest(page=page):
                self.results.append((200, json.dumps({'code': 0, 'data': page})))
                response = self.client.get('/instances?tenant=demo&selector=machine.virtual', headers=self.headers)
                self.assertEqual(response.status_code, 503)
                self.assertNotIn('data', response.json)

    def test_invalid_input_stays_local(self) -> None:
        for path in [self.path + '&tenant=demo', self.path + '&group=other', self.path.replace('vm003', ''),
                     self.path.replace('machine.virtual', 'machine*'), '/instance']:
            self.assertEqual(self.client.get(path, headers=self.headers).status_code, 400)
        for raw in ('[]', '{', self.content.replace('vm003', 'vm004'), self.content.replace('.virtual', ''),
                    '{"configId":"vm004",' + self.content[1:]):
            r = self.client.post(self.path, data=raw, content_type='application/json', headers=self.headers)
            self.assertEqual(r.status_code, 400)
        for digest in ('', 'NOT_EXISTS', 'x' * 32):
            r = self.client.put(self.path, headers={**self.headers, 'casMd5': digest}, json=json.loads(self.content))
            self.assertEqual(r.status_code, 400)
        self.assertFalse(self.calls)

    def test_create_preserves_body_identity_and_caller(self) -> None:
        self.results.append((200, '{"code":0,"data":true}'))
        result = self.client.post(self.path, data=self.content, headers=self.headers, content_type='application/json')
        self.assertEqual(result.status_code, 201)
        request, = self.calls
        self.assertEqual(request.path, '/nacos/v3/admin/cs/config')
        self.assertEqual(request.headers['Authorization'], self.headers['Authorization'])
        self.assertEqual(request.headers['casMd5'], 'NOT_EXISTS')
        self.assertEqual(request.form.to_dict(), dict(namespaceId='demo', groupName='machine', dataId='vm003',
                                                      type='json', content=self.content))

    def test_instance_size_is_decided_by_nacos(self) -> None:
        content = self.content.replace('443', 'x' * (1024 * 1024))
        self.results.append((200, '{"code":0,"data":true}'))
        r = self.client.post(self.path, headers=self.headers, data=content, content_type='application/json')
        self.assertEqual(r.status_code, 201)
        self.assertEqual(parse_qs(self.calls[0].get_data(as_text=True))['content'], [content])

    def test_ambiguous_publication_is_never_repeated(self) -> None:
        for status, body, expected in [(200, '{"code":0,"data":false}', 'REJECTED'),
                                       (413, '', 'REJECTED'),
                                       (200, '{"code":400,"data":false}', 'REJECTED'),
                                       (200, '{"code":0,"data":1}', 'UNKNOWN'), (502, 'bad gateway', 'UNKNOWN'),
                                       (200, '{}', 'UNKNOWN'), (200, '{"code":403}', 'FORBIDDEN')]:
            self.results.append((status, body))
            r = self.client.put(self.path, headers={**self.headers, 'casMd5': self.digest},
                                data=self.content, content_type='application/json')
            self.assertEqual(r.json['code'], expected)
            request, = self.calls
            self.assertEqual(request.headers['casMd5'], self.digest)
            self.calls.clear()

    def test_missing_instance_with_nacos_error_data(self) -> None:
        for body in ('{"code":20004}', '{"code":20004,"data":"not found"}'):
            self.results.append((404, body))
            r = self.client.get(self.path, headers=self.headers)
            self.assertEqual((r.status_code, r.json['code']), (404, 'NOT_FOUND'))

    def test_delete_requires_positive_identity_or_confirmed_absence(self) -> None:
        mismatch = json.dumps({'code': 0, 'data': {'content': self.content.replace('vm003', 'vm004'), 'md5': self.digest}})
        for status, body, expected in [(403, '', 403), (404, '{}', 503), (200, mismatch, 404),
                                       (200, '{"code":0,"data":null}', 503), (404, '{"code":20004}', 200)]:
            self.results.append((status, body))
            r = self.client.delete(self.path, headers=self.headers)
            self.assertEqual(r.status_code, expected)
            self.assertEqual([req.method for req in self.calls], ['GET'])
            self.calls.clear()

    def test_delete_does_not_validate_legacy_field_values(self) -> None:
        legacy = self.content.replace('443', '70000')
        self.results.extend([(200, json.dumps({'code': 0, 'data': {'content': legacy, 'md5': self.digest}})),
                             (200, '{"code":0,"data":true}')])
        result = self.client.delete(self.path, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertEqual([r.method for r in self.calls], ['GET', 'DELETE'])
        self.assertEqual(self.calls[0].args, self.calls[1].args)
