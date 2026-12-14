import secrets
import unittest

from aiohttp import web
from aiohttp.test_utils import TestServer

import csc_sdk as sdk


class Transport(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = []
        self.result = True
        self.code = 0
        self.status = 200

        async def serve(request):
            self.calls.append(request.headers.get('casMd5'))
            if request.path.endswith('/login'):
                return web.json_response(dict(accessToken=secrets.token_hex(), tokenTtl=20))
            if self.result == 'lost':
                request.transport.close()
            return web.json_response(dict(code=self.code, data=self.result), status=self.status)

        app = web.Application()
        app.router.add_route('*', '/{path:.*}', serve)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        base = str(server.make_url('/'))
        self.client = sdk.Manager(base, base, 'tenant', 'user', secrets.token_hex(), cache=sdk.CacheOptions(enabled=False))
        await self.client.__aenter__()
        self.addAsyncCleanup(self.client.close)

    async def test_invalid_digest_rejected_before_login(self):
        for digest in (None, '', 'x' * 32, 'f' * 31):
            with self.assertRaises(ValueError):
                await self.client.publish('vm', 'a', {}, digest)
        self.assertEqual(self.calls, [])

    async def test_conditional_headers(self):
        self.assertEqual(self.calls, [])
        await self.client.create('vm', 'a', {})
        await self.client.publish('vm', 'a', {}, 'a' * 32)
        self.assertEqual(self.calls, [None, 'NOT_EXISTS', 'a' * 32])

    async def test_lost_or_malformed_response_is_unknown_without_replay(self):
        for result in ('lost', None, 'true'):
            self.result = result
            with self.assertRaises(sdk.WriteUnknown) as error:
                await self.client.publish('vm.child', 'a', {}, 'NOT_EXISTS')
            self.assertEqual((error.exception.category, error.exception.config_id), ('vm.child', 'a'))
        self.assertEqual(self.calls.count('NOT_EXISTS'), 3)

    async def test_false_is_rejected_without_inventing_conflict(self):
        self.result = False
        with self.assertRaises(sdk.Refused) as error:
            await self.client.publish('vm', 'a', {}, 'NOT_EXISTS')
        self.assertEqual(error.exception.outcome, 'REJECTED')

    async def test_only_native_code_confirms_absence(self):
        self.status = 404
        with self.assertRaises(sdk.Refused):
            await self.client.get('vm', 'a')
        self.code = 20004
        self.assertIsNone(await self.client.get('vm', 'a'))

    async def test_ambiguous_http_conflict_is_not_a_confirmed_version_conflict(self):
        self.status, self.result = 409, False
        with self.assertRaises(sdk.Refused) as error:
            await self.client.create('vm', 'a', {})
        self.assertEqual(error.exception.outcome, 'REJECTED')

    async def test_explicit_cas_conflict(self):
        self.status, self.code, self.result = 409, 'CAS_CONFLICT', False
        with self.assertRaises(sdk.Conflict):
            await self.client.publish('vm', 'a', {}, 'f' * 32)
