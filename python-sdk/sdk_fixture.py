import asyncio
import hashlib
import json
import secrets

import csc_sdk as sdk


def value(key, n):
    content = json.dumps(dict(category='vm', configId=key, version=n))
    return sdk.Value(content, hashlib.md5(content.encode()).hexdigest())


class Remote(sdk.Reader):
    def __init__(self, cache, user='user'):
        super().__init__('http://server', 'http://adapter', 'tenant', user, secrets.token_hex(), cache=cache)
        self.rows = {}
        self.hidden = set()
        self.hooks = {}
        self.failure = self.denied = None
        self.gate = asyncio.Event()
        self.started = asyncio.Event()
        self.reads = asyncio.Queue()

    async def _connect(self):
        return self

    async def confirm(self, key, group):
        if not self.hooks[key]:
            raise ConnectionError()

    async def add_listener(self, key, group, cb):
        self.hooks.setdefault(key, set()).add(cb)

    async def remove_listener(self, key, group, cb):
        self.hooks[key].remove(cb)

    async def change(self, key, n):
        if n is None:
            self.rows.pop(key)
        else:
            self.rows[key] = value(key, n)
        for cb in tuple(self.hooks[key]):
            await cb()

    async def list(self, selector, page, page_size):
        if self.failure:
            raise self.failure
        return dict(items=[dict(category='vm', group='vm', dataId=k) for k in self.rows if k not in self.hidden], hasMore=False)

    async def get(self, category, config_id):
        if config_id == self.denied:
            raise sdk.Refused(403, 'AUTH')
        if config_id == 'blocked':
            self.started.set()
            await self.gate.wait()
        self.reads.put_nowait(config_id)
        return self.rows.get(config_id)
