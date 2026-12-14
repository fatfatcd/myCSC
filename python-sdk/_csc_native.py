"""Compatibility layer for nacos-sdk-python 2.0.11 and Nacos 3.3.1."""
import asyncio
import logging
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from weakref import WeakSet

from grpc import RpcError
from v2.nacos import ClientConfig, NacosConfigService
from v2.nacos.common.nacos_exception import NacosException
from v2.nacos.config.model.config import ConfigListenContext
from v2.nacos.config.model.config_request import ConfigBatchListenRequest
from v2.nacos.config.model.config_response import ConfigChangeBatchListenResponse
from v2.nacos.config.util.config_client_util import get_config_cache_key


class Native:
    def __init__(self, reader):
        url = urlsplit(reader._base)
        self.tmp = TemporaryDirectory(prefix='csc-native-')
        cfg = ClientConfig(server_addresses=url.netloc, namespace_id=reader._tenant,
                           log_dir=self.tmp.name, log_level=logging.CRITICAL)
        cfg.set_cache_dir(self.tmp.name)
        cfg.tls_config.enabled = url.scheme == 'https'
        self.service = NacosConfigService(cfg)
        proxy = self.proxy = self.service.grpc_client_proxy
        self.lock = asyncio.Lock()
        self._registered = {}
        self._lost = WeakSet()

        # The native SDK derives file names from data IDs. Only our scoped store
        # persists bodies; gRPC is a notification channel, never a cache source.
        async def empty(*_):
            return '', ''

        self.service.config_info_cache.get_config_cache = empty
        self.service.config_info_cache.write_config_to_cache = empty

        async def inject(headers):
            headers['accessToken'] = await reader._token()

        proxy.nacos_server_connector.inject_security_info = inject
        send = proxy.request_config_server
        self._send = send

        # 3.3.1 authorizes a batch against its outer group/dataId.
        async def scoped(rpc, request, response_type):
            if not isinstance(request, ConfigBatchListenRequest):
                return await send(rpc, request, response_type)
            result = response_type()
            for member in request.configListenContexts:
                single = ConfigBatchListenRequest(group=member.group, dataId=member.dataId,
                    tenant=member.tenant, listen=request.listen, configListenContexts=[member])
                try:
                    reply = await send(rpc, single, response_type)
                except NacosException as exc:
                    reader._disconnected(exc)
                    continue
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
                        if rpc.is_shutdown():
                            return
                    if rpc.current_connection is conn and not rpc.is_shutdown():
                        self._lost.add(conn)
                        reader._disconnected(ConnectionError())
                        await proxy.config_subscribe_manager.batch_set_config_changed(int(rpc.labels['taskId']))
                        await rpc.switch_server_async(None, False)
                rpc._server_request_watcher = watch_stream
            return rpc

        factory.create_client = create_watched

    async def confirm(self, data_id, group):
        """is_running() alone remains true during a stream replacement in 2.0.11."""
        tenant = self.service.namespace_id
        manager = self.proxy.config_subscribe_manager
        key = get_config_cache_key(data_id, group, tenant)
        entry = manager.subscribe_cache_map[key]
        rpc = await self.proxy.fetch_rpc_client(entry.task_id)
        conn = rpc.current_connection
        if conn is None or conn in self._lost:
            raise ConnectionError('Listener reconnecting')
        if self._registered.get(key) is conn:
            return
        context = ConfigListenContext(group=group, dataId=data_id, tenant=tenant, md5=entry.md5)
        request = ConfigBatchListenRequest(group=group, dataId=data_id, tenant=tenant,
                                           configListenContexts=[context])
        await self._send(rpc, request, ConfigChangeBatchListenResponse)
        if conn is not rpc.current_connection or conn in self._lost:
            raise ConnectionError('Listener connection changed')
        self._registered[key] = conn

    async def add_listener(self, data_id, group, cb):
        async with self.lock:
            await self.service.add_listener(data_id, group, cb)
            self.proxy.execute_config_listen_channel.put_nowait(None)

    async def remove_listener(self, data_id, group, cb):
        async with self.lock:
            await self.service.remove_listener(data_id, group, cb)
            # 2.0.11 retains the entry (and continues querying) after removal.
            manager = self.proxy.config_subscribe_manager
            key = get_config_cache_key(data_id, group, self.service.namespace_id)
            async with manager.lock:
                entry = manager.subscribe_cache_map.get(key)
                if entry and not entry.cache_data_listeners:
                    del manager.subscribe_cache_map[key]
                    self._registered.pop(key, None)

    async def shutdown(self):
        self.proxy.stop_event.set()
        self.proxy.execute_config_listen_channel.put_nowait(None)
        try:
            await self.service.shutdown()
        finally:
            self.tmp.cleanup()
