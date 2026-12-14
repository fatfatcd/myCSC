"""Exercise discovery-only downtime, offline restart and reconciliation."""

import json
import os
import subprocess
from pathlib import Path

import anyio
from csc_sdk import CacheOptions, Event, Manager, Reader, Subscription


async def recovery(base: str, gate: str, directory: Path, *, password: str) -> None:
    category = 'machine.virtual'
    cache = CacheOptions(directory=directory)
    java = ['java', '-Duser.home=' + str(directory), '-cp', 'starter/target/classes:starter/target/dependency/*',
            'integration/RecoveryProbe.java', base, gate, str(directory)]
    send, receive = anyio.create_memory_object_stream[Event](20)

    async def changed(event: Event) -> None:
        await send.send(event)

    async def barrier(name: str, handle: Subscription | None = None, state: str = 'READY') -> None:
        with anyio.fail_after(35):
            while not (directory / name).exists() or (handle and handle.status().state != state):
                assert probe.poll() is None, f'Java stopped before {name}'
                await anyio.sleep(.05)

    async def delta() -> tuple[str, str, str | None]:
        with anyio.fail_after(25):
            event = await receive.receive()
        assert event.category == category
        port = json.loads(event.content)['port']['value'] if event.content else None
        return event.kind, event.config_id, port

    async with send, receive, Manager(base, gate, 'public', 'nacos', password) as manager:
        async def modify(port: str) -> None:
            value = await manager.get(category, 'lost-java')
            assert value
            await manager.publish(category, 'lost-java', {'port': {'type': 'port', 'value': port}}, value.digest)

        with subprocess.Popen(java, env=dict(os.environ, CSC_PASSWORD=password)) as probe:
            try:
                async with Reader(base, gate, 'public', 'reader', password, cache=cache) as reader:
                    handle = await reader.subscribe(category, changed, refresh=.5)
                    first = await handle.get_initial_configs(10)
                    assert first.source == 'SERVER' and len(first.configs) == 2
                    await barrier('online', handle)
                    (directory / 'outage').touch()
                    await barrier('degraded', handle, 'DEGRADED')
                    stamp = handle.status().last_full_sync_time
                    await modify('443')
                    assert await delta() == ('UPSERT', 'lost-java', '443')
                    assert handle.status().state == 'DEGRADED'
                    await barrier('updated')
                async with Reader(base, gate, 'public', 'reader', password, cache=cache) as reader:
                    handle = await reader.subscribe(category, changed, refresh=.5)
                    cached = await handle.get_initial_configs(10)
                    assert (cached.source, cached.state, cached.last_full_sync_time) == ('CACHE', 'DEGRADED', stamp)
                    assert {c.config_id: json.loads(c.content)['port']['value'] for c in cached.configs} == {
                        'lost-java': '443', 'lost-python': '444'}
                    await barrier('cached')
                    await modify('444')
                    await manager.remove(category, 'lost-python')
                    await manager.create(category, 'new', {'port': {'type': 'port', 'value': '443'}})
                    (directory / 'outage').unlink()
                    assert {await delta() for _ in range(3)} == {('UPSERT', 'lost-java', '444'),
                        ('UPSERT', 'new', '443'), ('DELETE', 'lost-python', None)}
                    with anyio.fail_after(10):
                        while handle.status().state != 'READY':
                            await anyio.sleep(.05)
                    assert handle.status().last_full_sync_time > stamp
                    assert await anyio.to_thread.run_sync(lambda: probe.wait(timeout=30)) == 0
                    assert receive.statistics().current_buffer_used == 0
            finally:
                if probe.poll() is None:
                    probe.kill()
    print('PASS IT-04/24: discovery outage, native change, offline restart and three recovery deltas per SDK')
