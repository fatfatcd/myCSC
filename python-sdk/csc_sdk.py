"""Tenant-bound asynchronous CSC configuration clients."""
import asyncio
import json
import re
import time
from urllib.parse import urlsplit

import aiohttp

from _csc_cache import Snapshots
from _csc_native import Native
from _csc_subscription import Subscription
from _csc_types import (NOT_EXISTS, CacheOptions, Config, Conflict, Event, InitialConfigs,
                        Refused, Status, SubscriptionClosed, Value, WriteUnknown,
                        checked_value, matches, positive, required)

__all__ = ['CacheOptions', 'Config', 'Conflict', 'Event', 'InitialConfigs', 'Manager',
           'NOT_EXISTS', 'Reader', 'Refused', 'Status', 'Subscription', 'SubscriptionClosed',
           'Value', 'WriteUnknown']


class Reader:
    def __init__(self, nacos: str, adapter: str, tenant: str, username: str, password: str,
                 *, cache: CacheOptions | None = None):
        for url in (nacos, adapter):
            u = urlsplit(required(url))
            if (u.scheme not in ('http', 'https') or not u.hostname or u.username is not None
                    or '?' in url or '#' in url or u.port == 0 or any(c.isspace() for c in url)):
                raise ValueError('Invalid endpoint')
        self._base, self._adapter = nacos.rstrip('/'), adapter.rstrip('/')
        self._config = self._base + '/v3/admin/cs/config'
        self._tenant = required(tenant)
        self._credentials = dict(username=required(username), password=required(password))
        self._until = 0
        self._auth_lock, self._native_lock = asyncio.Lock(), asyncio.Lock()
        self._native = self._session = None
        self._subs: set[Subscription] = set()
        self._store = Snapshots(cache or CacheOptions(), (self._base, self._adapter, tenant, username))

    async def __aenter__(self):
        if self._session is not None:
            raise RuntimeError('Client already opened')
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        return self

    async def _token(self) -> str:
        async with self._auth_lock:
            if time.monotonic() >= self._until:
                async with self._session.post(self._base + '/v3/auth/user/login', data=self._credentials,
                                              allow_redirects=False) as r:
                    if r.status != 200:
                        raise Refused(r.status, 'LOGIN')
                    j = await r.json(content_type=None)
                    if not isinstance(j, dict) or not j.get('accessToken'):
                        raise Refused(200, 'LOGIN')
                    self._bearer = required(j['accessToken'])
                    self._until = time.monotonic() + positive(j['tokenTtl']) / 2
            return self._bearer

    async def _call(self, method, url, params, cas=None, *, category=None):
        for attempt in range(2):
            token = await self._token()
            headers = {'Authorization': 'Bearer ' + token}
            if cas is not None:
                headers['casMd5'] = cas
            args = {'data' if method == 'POST' else 'params': params}
            try:
                async with self._session.request(method, url, headers=headers, allow_redirects=False, **args) as r:
                    if r.status == 401 and not attempt:
                        if self._bearer == token:
                            self._until = 0
                        continue
                    if r.status in (401, 403):
                        raise Refused(r.status, 'AUTH')
                    if r.status >= 500 or r.status in (408, 429):
                        raise ConnectionError('Service unavailable')
                    if r.status == 409 and method == 'POST':
                        try:
                            refusal = await r.json(content_type=None)
                        except ValueError:
                            raise Refused(409, 'HTTP') from None
                        if isinstance(refusal, dict) and refusal.get('code') == 'CAS_CONFLICT':
                            raise Conflict(409, 'CAS_CONFLICT')
                        raise Refused(409, 'HTTP')
                    if r.status != 200 and not (method == 'GET' and r.status == 404):
                        raise Refused(r.status, 'HTTP')
                    j = await r.json(content_type=None)
                    if not isinstance(j, dict):
                        raise ValueError('Invalid response')
                    code = j.get('code')
                    if method == 'GET' and url == self._config and code == 20004:
                        return None
                    if code in (401, 403, 10001, 10002, 10003):
                        raise Refused(r.status, code)
                    if method != 'GET' and j.get('data') is False:
                        raise Refused(r.status, code or 'FALSE')
                    if url == self._config and type(code) is not int:
                        raise ValueError('Invalid response code')
                    if r.status != 200 or code not in (None, 0):
                        raise Refused(r.status, code)
                    if j.get('data') is None or (method != 'GET' and j['data'] is not True):
                        raise ValueError('Invalid response data')
                    return j['data']
            except (aiohttp.ClientError, OSError, asyncio.TimeoutError, ValueError) as exc:
                if method != 'GET':
                    raise WriteUnknown(category, params['dataId']) from exc
                raise

    def _params(self, category, config_id):
        return dict(namespaceId=self._tenant, groupName=required(category).split('.')[0], dataId=required(config_id))

    async def get(self, category: str, config_id: str) -> Value | None:
        data = await self._call('GET', self._config, self._params(category, config_id))
        if data is None:
            return None
        return checked_value((category, config_id), data['content'], data['md5'])

    async def list(self, selector, page=1, page_size=50):
        result = await self._call('GET', self._adapter + '/instances', dict(
            tenant=self._tenant, selector=required(selector), page=page, pageSize=page_size))
        if ((result['page'], result['pageSize']) != (page, page_size)
                or not isinstance(result['hasMore'], bool) or not isinstance(result['items'], list)):
            raise ValueError('Invalid membership page')
        for item in result['items']:
            cat = required(item['category'])
            if not matches(selector, cat) or item['group'] != cat.split('.')[0] or not required(item['dataId']):
                raise ValueError('Unexpected member')
        return result

    def _disconnected(self, error: Exception) -> None:
        self._until = 0
        for sub in self._subs:
            sub.disconnected(error)

    async def _connect(self) -> Native:
        async with self._native_lock:
            if self._native is None:
                native = Native(self)
                try:
                    await native.proxy.start()
                except (Exception, asyncio.CancelledError):
                    await native.shutdown()
                    raise
                self._native = native
            if not await self._native.service.server_health():
                raise ConnectionError('Listener disconnected')
            return self._native

    async def subscribe(self, selector, callback, refresh=5, *, timeout=10,
                        on_status=None, on_error=None) -> Subscription:
        """Start immediately. Coroutine callbacks run on the loop, sync callbacks in workers."""
        prefix = required(selector).removesuffix('*')
        if (not prefix.strip() or '*' in prefix or not callable(callback) or not self._session
                or self._session.closed or any(f is not None and not callable(f) for f in (on_status, on_error))):
            raise ValueError('Invalid subscription')
        sub = Subscription(self, selector, callback, positive(refresh), positive(timeout), on_status, on_error)
        self._subs.add(sub)
        return sub

    async def unsubscribe(self, handle: Subscription) -> None:
        if handle in self._subs:
            await handle.close()

    async def close(self) -> None:
        for sub in list(self._subs):
            await sub.close()
        if self._native:
            await self._native.shutdown()
            self._native = None
        if self._session:
            await self._session.close()
        self._until = 0

    async def __aexit__(self, *_):
        await self.close()


class Manager(Reader):
    async def create(self, category, config_id, fields) -> str:
        return await self.publish(category, config_id, fields, NOT_EXISTS)

    async def publish(self, category, config_id, fields, expected_digest: str) -> str:
        if expected_digest != NOT_EXISTS and not re.fullmatch('[0-9a-fA-F]{32}', required(expected_digest)):
            raise ValueError('Expected NOT_EXISTS or previous MD5')
        if {'category', 'configId'}.intersection(fields):
            raise ValueError('Reserved field')
        params = self._params(category, config_id)
        params.update(type='json', content=json.dumps(dict(fields, category=category, configId=config_id), allow_nan=False))
        await self._call('POST', self._config, params, expected_digest, category=category)
        return 'SUCCESS'

    async def remove(self, category, config_id) -> None:
        if await self.get(category, config_id) is not None:
            await self._call('DELETE', self._config, self._params(category, config_id), category=category)
