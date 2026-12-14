"""Async discovery, listener reconciliation and the initial delivery barrier."""
import asyncio
import time

import aiohttp
from grpc import RpcError
from v2.nacos.common.nacos_exception import NacosException

from _csc_delivery import Delivery
from _csc_types import Config, InitialConfigs, Key, Refused, SubscriptionClosed, Value, positive

_DISK_ERRORS = (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError)
_TRANSIENT = (OSError, asyncio.TimeoutError, aiohttp.ClientError, RpcError, NacosException)


class Subscription(Delivery):
    def __init__(self, reader, selector, callback, refresh, timeout, on_status, on_error):
        super().__init__(selector, callback, on_status, on_error)
        self.reader, self.refresh = reader, refresh
        self._store = reader._store
        self._offline = self._store.options.enabled and self._store.options.allow_offline_startup
        self._start = time.monotonic()
        self._deadline = self._start + timeout
        self._attempt = self._alarm = None
        self._wait_end = self._deadline
        self._timeout_seen = False
        self._completed = self._failure = self._scope = None
        self._ready = asyncio.Event()
        self._listeners = {}
        self._next_full = 0
        self._phase, self._key = 'DISCOVERY', None
        self._task = asyncio.create_task(self._run())

    async def get_initial_configs(self, timeout: float | None = None) -> InitialConfigs:
        """Wait within the registration budget; a shorter wait also starts at registration."""
        end = self._deadline if timeout is None else min(self._deadline, self._start + positive(timeout))
        available = self._ready.is_set()
        if not available:
            if self._offline and time.monotonic() < end < self._wait_end:
                self._wait_end = end
                if self._attempt:
                    self._arm_timeout()
            try:
                await asyncio.wait_for(self._ready.wait(), max(0, end - time.monotonic()))
            except asyncio.TimeoutError:
                self._timeout_seen = True
                raise
        if self._closed:
            raise SubscriptionClosed()
        if self._failure:
            raise self._failure
        # A later call may take an already completed result, never start a new wait budget.
        if self._completed > end and not (available and self._timeout_seen):
            self._timeout_seen = True
            raise asyncio.TimeoutError()
        if not self._released:
            self._released = True
            for key in self._latest.keys() | self._delivered.keys():
                self._schedule(key)
        return self._initial

    def _arm_timeout(self) -> None:
        if self._alarm:
            self._alarm.cancel()
        delay = (self._wait_end - time.monotonic()) * (.8 if self._offline else 1)
        self._alarm = asyncio.get_running_loop().call_later(delay, self._attempt.cancel)

    async def _load(self) -> None:
        if self._initial or time.monotonic() >= self._deadline:
            await self._full()
            return
        self._attempt = asyncio.create_task(self._full())
        self._arm_timeout()
        try:
            await self._attempt
        except asyncio.CancelledError as exc:
            if self._closed:
                raise
            raise asyncio.TimeoutError() from exc
        finally:
            self._alarm.cancel()
            self._attempt = None
            self._wait_end = self._deadline

    def disconnected(self, error: Exception) -> None:
        self._error('LISTEN', error)
        self._next_full = 0
        self._wake.set()

    async def _discover(self) -> set[Key]:
        self._phase, self._key = 'DISCOVERY', None
        page, members = 1, set()
        while True:
            result = await self.reader.list(self.selector, page, 100)
            members.update((m['category'], m['dataId']) for m in result['items'])
            if not result['hasMore']:
                return members
            page += 1

    async def _detach(self, key: Key) -> None:
        if key in self._listeners:
            native, listener = self._listeners.pop(key)
            await native.remove_listener(key[1], key[0].split('.')[0], listener)

    async def _disk(self, operation, *args) -> None:
        if self._store.options.enabled:
            try:
                await asyncio.to_thread(operation, *args)
            except _DISK_ERRORS as exc:
                self._error('PERSIST', exc)
            else:
                if operation == self._store.save:
                    self._issues.pop(('PERSIST', None), None)

    async def _read(self, key: Key, listed: bool) -> Value | None:
        self._key, self._phase = key, 'LISTEN'
        if listed and key not in self._listeners:
            native = await self.reader._connect()

            async def changed(*_):
                self._mark(key)

            await native.add_listener(key[1], key[0].split('.')[0], changed)
            self._listeners[key] = native, changed
        if key in self._listeners:
            native, _ = self._listeners[key]
            try:
                await native.confirm(key[1], key[0].split('.')[0])
            except NacosException as exc:
                if exc.error_code in (401, 403, 10001, 10002, 10003):
                    raise Refused(403, exc.error_code) from exc
                raise
        self._phase = 'READ'
        value = await self.reader.get(*key)
        if value is None:
            await self._detach(key)
            await self._disk(self._store.invalidate, key, False)
        elif key not in self._listeners:
            # A filtered or shifting page did not include a still readable key.
            return await self._read(key, True)
        return value

    async def _full(self) -> None:
        if self._scope is None:
            members = await self._discover()
            if self._initial is None:
                self._scope = members
        else:
            members = self._scope
        self._phase, self._key = 'LISTEN', None
        if members or self._listeners:
            await self.reader._connect()
        values = {}
        # Listing is permission filtered. Missing rows require positive 20004
        # confirmation, including those known only from an offline snapshot.
        for key in sorted(members | self._latest.keys() | self._listeners.keys()):
            if key in self._blocked and key not in members:
                continue
            try:
                value = await self._read(key, key in members)
            except Refused as exc:
                if self._initial is None or exc.code == 'LOGIN' or exc.status >= 500:
                    raise
                await self._failed(exc)
                continue
            self._blocked.discard(key)
            if self._initial:
                self._update(key, value)
            if value is not None:
                values[key] = value
        if self._blocked:
            return
        self._scope = None
        stamp = time.time()
        await self._disk(self._store.save, self.selector, values, stamp)
        self._issues = {k: v for k, v in self._issues.items() if k[0] in ('PERSIST', 'CALLBACK', 'SLOW_CALLBACK')}
        self._accept(values, stamp, 'SERVER')

    def _accept(self, values: dict[Key, Value], stamp: float, source: str) -> None:
        self._stamp = stamp
        if self._initial is None:
            self._latest, self._delivered = values, values.copy()
            configs = tuple(Config(*k, v.content, v.digest) for k, v in sorted(values.items()))
            self._initial = InitialConfigs(configs, source, stamp, 'DEGRADED' if self._issues else 'READY')
            self._completed = time.monotonic()
            self._ready.set()
        else:
            for key in self._latest.keys() | values.keys() | self._delivered.keys():
                self._update(key, values.get(key))
        self._health()

    async def _recover_cache(self) -> None:
        if not self._offline or self._initial or self._failure:
            return
        self._offline = False
        try:
            values, stamp = await asyncio.wait_for(asyncio.to_thread(self._store.load, self.selector),
                                                    self._deadline - time.monotonic())
        except (_DISK_ERRORS + (asyncio.TimeoutError,)):
            return
        self._scope = None
        self.reader._until = 0
        self._accept(values, stamp, 'CACHE')

    async def _failed(self, exc: Exception) -> None:
        transient = isinstance(exc, _TRANSIENT) or (isinstance(exc, Refused) and exc.status >= 500)
        if not transient:
            if isinstance(exc, Refused):
                # Revocation permanently invalidates this handle's original result,
                # even after background reconciliation restores live access.
                self._failure = exc
                affected = None if exc.code == 'LOGIN' else self._key
                for key in [affected] if affected else list(self._listeners):
                    self._blocked.add(key)
                    self._reset(key)
                    await self._detach(key)
                await self._disk(self._store.invalidate, affected, True)
            if self._initial is None:
                self._completed, self._failure = time.monotonic(), exc
                self._ready.set()
        stage = 'AUTH' if isinstance(exc, Refused) and exc.code in ('LOGIN', 'AUTH', 401, 403) else self._phase
        self._error(stage, exc, self._key, failed=not transient)
        if transient:
            await self._recover_cache()
        self._next_full = time.monotonic() + min(self.refresh, .25 if self._initial is None else 1)

    async def _run(self) -> None:
        while not self._closed:
            self._wake.clear()
            if time.monotonic() >= self._next_full:
                self._next_full = time.monotonic() + self.refresh
                try:
                    await self._load()
                except Exception as exc:
                    await self._failed(exc)
                    if self._failure and self._initial is None:
                        return
            if self._initial:
                dirty, self._dirty = self._dirty, set()
                for key in dirty - self._blocked:
                    try:
                        value = await self._read(key, key in self._listeners)
                        changed = self._latest.get(key) != value
                        self._update(key, value)
                        if changed and not self._blocked:
                            await self._disk(self._store.save, self.selector, self._latest.copy(), self._stamp)
                        self._health()
                    except Exception as exc:
                        await self._failed(exc)
            try:
                await asyncio.wait_for(self._wake.wait(), max(0, self._next_full - time.monotonic()))
            except asyncio.TimeoutError:
                continue

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._ready.set()
        self._health()
        for timer in self._retries.values():
            timer.cancel()
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        for key in list(self._listeners):
            await self._detach(key)
        self.reader._subs.discard(self)
