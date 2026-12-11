"""Tenant-bound asynchronous CSC configuration clients."""
import asyncio
import json
import logging
import time
from dataclasses import dataclass
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import aiohttp
from grpc import RpcError
from v2.nacos import ClientConfig, NacosConfigService
from v2.nacos.config.model.config_request import ConfigBatchListenRequest


class Refused(RuntimeError):
    def __init__(self, status, code):
        super().__init__(f'Request refused: HTTP {status}, code={code}')
        self.status, self.code = status, code


@dataclass(frozen=True)
class Value:
    content: str
    digest: str


@dataclass(frozen=True)
class Event:
    kind: str
    category: str
    config_id: str
    value: Value | None


def required(s):
    if not isinstance(s, str) or not s.strip():
        raise ValueError('Missing parameter')
    return s


class Reader:
    def __init__(self, nacos, adapter, tenant, username, password):
        for url in (nacos, adapter):
            u = urlsplit(url)
            if u.scheme not in ('http', 'https') or not u.hostname or u.username is not None or u.query or u.fragment:
                raise ValueError('Invalid endpoint')
        self._base, self._adapter = nacos.rstrip('/'), adapter.rstrip('/')
        self._config = self._base + '/v3/admin/cs/config'
        self._tenant = required(tenant)
        self._credentials = dict(username=required(username), password=required(password))
        self._until = 0
        self._auth_lock, self._native_lock = asyncio.Lock(), asyncio.Lock()
        self._native = self._session = self._tmp = None
        self._subs = set()

    async def __aenter__(self):
        if self._session is not None:
            raise RuntimeError('Client already opened')
        self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10))
        try:
            await self._token()
        except BaseException:
            await self.close()
            raise
        return self

    async def _token(self):
        async with self._auth_lock:
            if time.monotonic() >= self._until:
                async with self._session.post(self._base + '/v3/auth/user/login', data=self._credentials, allow_redirects=False) as r:
                    if r.status != 200:
                        raise Refused(r.status, 'LOGIN')
                    j = await r.json(content_type=None)
                    self._bearer = required(j.get('accessToken'))
                    self._until = time.monotonic() + j['tokenTtl'] / 2
            return self._bearer

    async def _call(self, method, url, params, cas=None):
        for attempt in range(2):
            token = await self._token()
            headers = {'Authorization': 'Bearer ' + token}
            if cas is not None:
                headers['casMd5'] = required(cas)
            args = {'data' if method == 'POST' else 'params': params}
            async with self._session.request(method, url, headers=headers, allow_redirects=False, **args) as r:
                if r.status == 401 and not attempt:
                    if self._bearer == token:
                        self._until = 0
                    continue
                if r.status in (401, 403):
                    raise Refused(r.status, 'AUTH')
                j = await r.json(content_type=None)
                code = j.get('code')
                if method == 'GET' and url == self._config and code == 20004 and r.status in (200,404):
                    return None
                if r.status != 200 or (url == self._config and code != 0) or 'data' not in j:
                    raise Refused(r.status, code)
                return j['data']

    def _params(self, category, config_id):
        return dict(namespaceId=self._tenant, groupName=required(category).split('.')[0], dataId=required(config_id))

    async def get(self, category, config_id):
        data = await self._call('GET', self._config, self._params(category, config_id))
        if data is not None:
            obj = json.loads(data['content'])
            if (obj.get('category'), obj.get('configId')) != (category, config_id):
                raise ValueError('Instance identity mismatch')
            return Value(data['content'], required(data['md5']))

    async def list(self, selector, page=1, page_size=50):
        result = await self._call('GET', self._adapter + '/instances', dict(tenant=self._tenant, selector=required(selector), page=page, pageSize=page_size))
        if (result['page'], result['pageSize']) != (page, page_size) or not isinstance(result['hasMore'], bool):
            raise ValueError('Invalid membership page')
        for item in result['items']:
            cat = required(item['category'])
            match = cat.startswith(selector[:-1]) if selector.endswith('*') else cat == selector
            if not match or item['group'] != cat.split('.')[0] or not required(item['dataId']):
                raise ValueError('Unexpected member')
        return result

    async def subscribe(self, selector, callback, refresh=5):
        """Deliver Event objects to a synchronous callback on this event loop."""
        required(selector)
        if refresh <= 0 or not callable(callback) or not self._session or self._session.closed:
            raise ValueError('Invalid subscription')
        async with self._native_lock:
            if self._native is None:
                u = urlsplit(self._base)
                self._tmp = TemporaryDirectory(prefix='csc-native-')
                cfg = ClientConfig(server_addresses=u.netloc, namespace_id=self._tenant,
                                   log_dir=self._tmp.name, log_level=logging.CRITICAL)
                cfg.set_cache_dir(self._tmp.name)
                cfg.tls_config.enabled = u.scheme == 'https'
                self._native = NacosConfigService(cfg)
                proxy = self._native.grpc_client_proxy

                # 2.0.11's built-in AuthClient targets v1. Keep native gRPC but use v3 login.
                async def inject(headers):
                    headers['accessToken'] = await self._token()
                proxy.nacos_server_connector.inject_security_info = inject
                send = proxy.request_config_server

                # 3.3.1 authorizes a batch against its outer group/dataId.
                # Never combine different resources under one authorization check.
                async def scoped(rpc, request, response_type):
                    if not isinstance(request, ConfigBatchListenRequest):
                        return await send(rpc, request, response_type)
                    result = response_type()
                    for member in request.configListenContexts:
                        single = ConfigBatchListenRequest(group=member.group, dataId=member.dataId,
                            tenant=member.tenant, listen=request.listen, configListenContexts=[member])
                        reply = await send(rpc, single, response_type)
                        result.changedConfigs.extend(reply.changedConfigs)
                    return result
                proxy.request_config_server = scoped
                factory = proxy.rpc_client_manager
                create = factory.create_client

                async def create_watched(name, *args):
                    existing = name in factory.client_map
                    rpc = await create(name, *args)
                    if not existing:
                        watch = rpc._server_request_watcher

                        async def watch_stream(conn):
                            try:
                                await watch(conn)
                            except RpcError:
                                pass
                            if rpc.current_connection is conn and not rpc.is_shutdown():
                                await proxy.config_subscribe_manager.batch_set_config_changed(int(rpc.labels['taskId']))
                                await rpc.switch_server_async(None, False)
                        rpc._server_request_watcher = watch_stream
                    return rpc
                factory.create_client = create_watched
                await proxy.start()
        sub = Subscription(self, selector, callback, refresh)
        self._subs.add(sub)
        return sub

    async def unsubscribe(self, handle):
        if handle in self._subs:
            await handle.close()

    async def close(self):
        for sub in list(self._subs):
            await sub.close()
        if self._native:
            await self._native.shutdown()
            self._native = None
        if self._tmp:
            self._tmp.cleanup()
        if self._session:
            await self._session.close()
        self._until = 0

    async def __aexit__(self, *_):
        await self.close()


class Manager(Reader):
    async def publish(self, category, config_id, fields, expected_digest=None):
        if {'category', 'configId'}.intersection(fields):
            raise ValueError('Reserved field')
        params = self._params(category, config_id)
        params.update(type='json', content=json.dumps(dict(fields, category=category, configId=config_id)))
        if await self._call('POST', self._config, params, expected_digest) is not True:
            raise Refused(200, 'FALSE')

    async def remove(self, category, config_id):
        if await self.get(category, config_id) is not None:
            if await self._call('DELETE', self._config, self._params(category, config_id)) is not True:
                raise Refused(200, 'FALSE')


class Subscription:
    def __init__(self, reader, selector, callback, refresh):
        self.reader, self.selector, self.callback = reader, selector, callback
        self.refresh = refresh
        self.listeners, self.delivered = {}, {}
        self.dirty = set()
        self.wake = asyncio.Event()
        self.task = asyncio.create_task(self._run())

    async def _sync(self, key):
        cat, group, data_id = key
        if key not in self.listeners:
            async def changed(*_):
                self.dirty.add(key)
                self.wake.set()
            await self.reader._native.add_listener(data_id, group, changed)
            self.listeners[key] = changed
        value = await self.reader.get(cat, data_id)
        if value is None:
            if key in self.delivered:
                self.callback(Event('DELETE', cat, data_id, None))
                del self.delivered[key]
            await self.reader._native.remove_listener(data_id, group, self.listeners[key])
            del self.listeners[key]
        elif self.delivered.get(key) != value.digest:
            self.callback(Event('UPSERT', cat, data_id, value))
            self.delivered[key] = value.digest

    async def _run(self):
        deadline = 0
        while True:
            keys, self.dirty = self.dirty, set()
            self.wake.clear()
            if time.monotonic() >= deadline:
                deadline = time.monotonic() + self.refresh
                keys.update(self.listeners)
                try:
                    page = 1
                    while True:
                        result = await self.reader.list(self.selector, page, 100)
                        keys.update((m['category'], m['group'], m['dataId']) for m in result['items'])
                        if not result['hasMore']:
                            break
                        page += 1
                except Exception as exc:
                    logging.getLogger(__name__).debug('Discovery failed: %s', type(exc).__name__)
            for key in keys:
                try:
                    await self._sync(key)
                except Exception as exc:
                    logging.getLogger(__name__).debug('Subscription sync failed: %s', type(exc).__name__)
            try:
                await asyncio.wait_for(self.wake.wait(), max(0, deadline - time.monotonic()))
            except asyncio.TimeoutError:
                pass

    async def close(self):
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)
        for (_, group, data_id), cb in self.listeners.items():
            await self.reader._native.remove_listener(data_id, group, cb)
        self.listeners.clear()
        self.reader._subs.discard(self)
