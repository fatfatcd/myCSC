"""Per-handle health reporting and per-instance callback scheduling."""
import asyncio
import inspect
import logging

from _csc_types import Event, Key, Status, Value


class Delivery:
    def __init__(self, selector, callback, on_status, on_error):
        self.selector, self.callback = selector, callback
        self._on_status, self._on_error = on_status, on_error
        self._state = 'INITIALIZING'
        self._last_error = self._stage = None
        self._error_key = (None, None)
        self._issues = {}
        self._closed = False
        self._stamp = self._initial = None
        self._released = False
        self._latest: dict[Key, Value] = {}
        self._delivered: dict[Key, Value] = {}
        self._workers: dict[Key, asyncio.Task] = {}
        self._retries: dict[Key, asyncio.TimerHandle] = {}
        self._backoff: dict[Key, int] = {}
        self._blocked: set[Key] = set()
        self._dirty: set[Key] = set()
        self._wake = asyncio.Event()

    def status(self) -> Status:
        return Status(self.selector, self._state, self._initial is not None, len(self._latest),
                      self._stamp, self._last_error, self._stage, *self._error_key)

    def _notify(self, fn) -> None:
        if fn:
            try:
                fn(self.status())
            except Exception as exc:
                logging.getLogger(__name__).warning('Status observer failed: %s', type(exc).__name__)

    def _health(self) -> None:
        if self._closed:
            state = 'CLOSED'
        elif 'FAILED' in self._issues.values():
            state = 'FAILED'
        elif self._issues:
            state = 'DEGRADED'
        elif self._initial is None:
            state = 'INITIALIZING'
        else:
            state = 'READY'
        if state != self._state:
            self._state = state
            self._notify(self._on_status)

    def _error(self, stage: str, error: Exception, key: Key | None = None, *, failed=False) -> None:
        if self._closed:
            return
        self._stage, self._last_error = stage, type(error).__name__
        self._error_key = key or (None, None)
        issue = (stage, key)
        first = issue not in self._issues
        self._issues[issue] = 'FAILED' if failed else 'DEGRADED'
        self._health()
        if first or stage == 'CALLBACK':
            self._notify(self._on_error)

    def _mark(self, key: Key) -> None:
        if not self._closed and key not in self._blocked:
            self._dirty.add(key)
            self._wake.set()

    def _reset(self, key: Key) -> None:
        timer = self._retries.pop(key, None)
        if timer:
            timer.cancel()
        self._backoff.pop(key, None)
        self._issues.pop(('CALLBACK', key), None)

    def _update(self, key: Key, value: Value | None) -> None:
        if self._latest.get(key) != value:
            self._reset(key)
        if value is None:
            self._latest.pop(key, None)
        else:
            self._latest[key] = value
        self._schedule(key)

    def _schedule(self, key: Key) -> None:
        if (self._closed or not self._released or key in self._workers or key in self._blocked
                or key in self._retries or self._latest.get(key) == self._delivered.get(key)):
            return
        self._workers[key] = asyncio.create_task(self._deliver(key))

    async def _deliver(self, key: Key) -> None:
        try:
            while not self._closed and key not in self._blocked:
                value = self._latest.get(key)
                if self._delivered.get(key) == value:
                    return
                event = Event('UPSERT' if value else 'DELETE', *key, value)
                alarm = asyncio.get_running_loop().call_later(60, self._error, 'SLOW_CALLBACK', TimeoutError(), key)
                try:
                    if inspect.iscoroutinefunction(self.callback):
                        await self.callback(event)
                    else:
                        result = await asyncio.to_thread(self.callback, event)
                        if inspect.isawaitable(result):
                            await result
                except Exception as exc:  # Application code must not terminate synchronization.
                    self._error('CALLBACK', exc, key)
                    if self._closed or key in self._blocked:
                        return
                    if self._latest.get(key) != value:
                        self._reset(key)
                        continue
                    delay = self._backoff.get(key, 1)
                    self._backoff[key] = min(60, delay * 2)
                    self._retries[key] = asyncio.get_running_loop().call_later(delay, self._retry, key)
                    return
                finally:
                    alarm.cancel()
                    self._issues.pop(('SLOW_CALLBACK', key), None)
                if value is None:
                    self._delivered.pop(key, None)
                else:
                    self._delivered[key] = value
                self._reset(key)
                self._health()
        finally:
            self._workers.pop(key, None)

    def _retry(self, key: Key) -> None:
        self._retries.pop(key, None)
        self._mark(key)  # Always read the server again before a retry.
