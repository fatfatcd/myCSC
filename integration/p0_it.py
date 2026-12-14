"""Exercise both SDKs against one disposable cluster."""

import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import anyio

from integration.java_sdk_it import main
from integration.p0_fixture import discovery_gate, lose_publish_response, prepare, resume

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'python-sdk'))
from csc_sdk import CacheOptions, Event, Manager, Reader, Refused, WriteUnknown


async def check_unknown(proxy: str, api: str, password: str) -> None:
    async with Manager(proxy, api, 'public', 'nacos', password) as manager:
        try:
            await manager.create('machine.virtual', 'lost-python', {'port': {'type': 'port', 'value': '444'}})
        except WriteUnknown as exc:
            assert (exc.category, exc.config_id) == ('machine.virtual', 'lost-python')
        else:
            raise AssertionError('Lost response not reported')
        saved = await manager.get('machine.virtual', 'lost-python')
        assert saved and json.loads(saved.content)['port']['value'] == '444'


async def check_size(base: str, api: str, password: str) -> None:
    async with Manager(base, api, 'public', 'nacos', password) as manager:
        payload = 'x' * (2 * 1024 * 1024 - 1024)
        assert await manager.create('large', 'python', {'note': {'type': 'text', 'value': payload}}) == 'SUCCESS'
        first = await manager.get('large', 'python')
        assert first and json.loads(first.content)['note']['value'] == payload
        try:
            await manager.publish('large', 'python', {'note': {'type': 'text', 'value': payload + 'x' * 1024}}, first.digest)
        except Refused as exc:
            assert exc.status == 413
        else:
            raise AssertionError('Oversized configuration accepted')
        assert await manager.get('large', 'python') == first


async def scenario(base: str, api: str, password: str) -> None:
    store = prepare(base, api, password)
    with TemporaryDirectory(prefix='csc-p0-') as directory, lose_publish_response(base) as proxy:
        await check_unknown(proxy, api, password)
        await check_size(base, api, password)
        java = ['java', '-Duser.home=' + directory, '-cp', 'starter/target/classes:starter/target/dependency/*',
                'integration/P0Probe.java', base, api, proxy, directory]
        with subprocess.Popen(java, cwd=ROOT, env=dict(os.environ, CSC_PASSWORD=password)) as probe:
            try:
                cache = CacheOptions(directory=directory)
                send, receive = anyio.create_memory_object_stream[Event](100)
                async with Reader(base, api, 'public', 'reader', password, cache=cache) as client, send, receive:
                    handle = await client.subscribe('machine', send.send_nowait, refresh=1)
                    initial = await handle.get_initial_configs(10)
                    assert initial.source == 'SERVER' and len(initial.configs) == 15
                    assert {c.config_id for c in initial.configs} == {f'vm{i:02}' for i in range(15)}
                    assert {c.config_id for c in initial.configs if 'zone' in json.loads(c.content)} == {
                        f'vm{i:02}' for i in range(5)}
                    with anyio.fail_after(30):
                        while not Path(directory, 'subscribed').exists():
                            assert probe.poll() is None, 'Java failed before first delivery'
                            await anyio.sleep(0.1)
                    assert receive.statistics().current_buffer_used == 0
                    await anyio.to_thread.run_sync(resume, store)
                    remaining = {f'vm{i:02}' for i in range(5, 15)}
                    with anyio.fail_after(30):
                        while remaining:
                            event = await receive.receive()
                            assert event.kind == 'UPSERT' and event.category == 'machine'
                            assert event.content and json.loads(event.content)['zone']['value'] == '443'
                            remaining.remove(event.config_id)
                    with anyio.move_on_after(1.5):
                        await receive.receive()
                        raise AssertionError('Unexpected extra event')
                    await handle.close()
                assert probe.wait(timeout=35) == 0
            finally:
                if probe.poll() is None:
                    probe.kill()
    print('PASS IT-11, IT-31, IT-32: no replay, 15 initial (5 migrated), 10 changes per SDK, size rejection')
    from integration.recovery_checks import recovery
    with TemporaryDirectory(prefix='csc-recovery-') as directory, discovery_gate(Path(directory)) as gate:
        await recovery(base, gate, Path(directory), password=password)


def run(base: str, api: str, password: str) -> None:
    anyio.run(scenario, base, api, password)


if __name__ == '__main__':
    main(extra_probe=run)
