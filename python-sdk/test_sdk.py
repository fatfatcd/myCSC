import asyncio
import tempfile
import threading
import unittest
from pathlib import Path

import csc_sdk as sdk
from v2.nacos.common.nacos_exception import NacosException
from sdk_fixture import Remote, value


class Subscriptions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.cache = sdk.CacheOptions(directory=self.directory)
        self.events = asyncio.Queue()
        self.states = asyncio.Queue()
        self.reader = await self.open()

    async def open(self, cache=None, **kwargs):
        reader = Remote(cache or self.cache, **kwargs)
        await reader.__aenter__()
        self.addAsyncCleanup(reader.close)
        return reader

    async def start(self, **kwargs):
        return await self.reader.subscribe('vm', self.events.put, on_status=self.states.put_nowait, **kwargs)

    async def state(self, expected):
        status = await asyncio.wait_for(self.states.get(), 2)
        self.assertEqual(status.state, expected)
        return status

    async def test_initial_set_precedes_buffered_changes(self):
        self.reader.rows = {k: value(k, 1) for k in ('a', 'blocked')}
        h = await self.start()
        await asyncio.wait_for(self.reader.started.wait(), 1)
        await self.reader.change('a', 2)
        self.reader.gate.set()
        await self.state('READY')
        self.assertTrue(self.events.empty())
        initial = await h.get_initial_configs(1)
        self.assertEqual([c.content for c in initial.configs], [value(k, 1).content for k in ('a', 'blocked')])
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).value, value('a', 2))
        self.assertIs(await h.get_initial_configs(), initial)

    async def test_timeout_from_registration_and_close(self):
        self.reader.rows = {'blocked': value('blocked', 1)}
        h = await self.start(timeout=.05)
        await asyncio.sleep(.09)
        self.reader.gate.set()
        with self.assertRaises(asyncio.TimeoutError):
            await h.get_initial_configs(1)
        self.assertNotEqual(h.status().state, 'CLOSED')
        await h.close()
        with self.assertRaises(sdk.SubscriptionClosed):
            await h.get_initial_configs()

    async def test_short_wait_reserves_cache_time_during_stalled_read(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start()
        baseline = await h.get_initial_configs()
        await h.close()
        self.reader.rows['blocked'] = value('blocked', 1)
        cold = await self.start()
        await asyncio.wait_for(self.reader.started.wait(), 1)
        initial = await cold.get_initial_configs(.4)
        self.assertEqual(initial.source, 'CACHE')
        self.assertEqual(initial.configs, baseline.configs)

    async def test_failed_discovery_does_not_block_existing_listener(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start(refresh=.03)
        await h.get_initial_configs()
        await self.state('READY')
        self.reader.failure = ConnectionError()
        status = await self.state('DEGRADED')
        self.assertEqual(status.stage, 'DISCOVERY')
        await self.reader.change('a', 2)
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).value, value('a', 2))
        self.assertEqual(h.status().state, 'DEGRADED')
        self.reader.failure = None
        await self.state('READY')

    async def test_revocation_detaches_listener_without_delete(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start(refresh=.05)
        await h.get_initial_configs()
        await self.state('READY')
        self.reader.hidden.add('a')
        self.reader.denied = 'a'
        await self.state('FAILED')
        self.assertFalse(self.reader.hooks['a'])
        self.assertTrue(self.events.empty())
        offline = await self.open()
        offline.failure = ConnectionError()
        with self.assertRaises(asyncio.TimeoutError):
            await (await offline.subscribe('vm', self.events.put, timeout=.08)).get_initial_configs()
        self.reader.denied = None
        self.reader.hidden.clear()
        await self.state('READY')
        self.assertTrue(self.reader.hooks['a'])

    async def test_filtered_listing_needs_direct_confirmation(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start(refresh=.03)
        await h.get_initial_configs()
        self.reader.hidden.add('a')
        self.reader.rows['a'] = value('a', 2)
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).value, value('a', 2))
        self.reader.rows.clear()
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).kind, 'DELETE')

    async def test_revoked_member_does_not_stop_discovery_for_other_members(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start(refresh=.03)
        await h.get_initial_configs()
        await self.state('READY')
        self.reader.hidden.add('a')
        self.reader.denied = 'a'
        await self.state('FAILED')
        self.reader.rows['b'] = value('b', 1)
        self.assertEqual((await asyncio.wait_for(self.events.get(), .4)).config_id, 'b')
        self.assertEqual(h.status().state, 'FAILED')

    async def test_listener_denial_cannot_use_old_snapshot(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start()
        await h.get_initial_configs()
        await h.close()

        async def denied(key, group):
            raise NacosException(403, 'denied')

        self.reader.confirm = denied
        with self.assertRaises(sdk.Refused):
            await (await self.start()).get_initial_configs(.5)

    async def test_failed_callback_retries_after_fresh_read(self):
        errors = asyncio.Queue()
        self.reader.rows = {'a': value('a', 1)}

        async def reject(event):
            await self.events.put(event)
            if event.value == value('a', 2):
                raise ValueError('private payload')

        h = await self.reader.subscribe('vm', reject, refresh=60, on_error=errors.put_nowait)
        await h.get_initial_configs()
        await self.reader.change('a', 2)
        status = await asyncio.wait_for(errors.get(), 1)
        self.assertNotIn('private payload', str(status))
        self.assertEqual(status.stage, 'CALLBACK')
        self.reader.rows['a'] = value('a', 3)
        self.assertEqual(self.events.get_nowait().value, value('a', 2))
        self.assertEqual((await asyncio.wait_for(self.events.get(), 2)).value, value('a', 3))

    async def test_slow_sync_callback_isolated_and_coalesced(self):
        release = threading.Event()
        self.addCleanup(release.set)
        loop = asyncio.get_running_loop()
        self.reader.rows = {k: value(k, 1) for k in 'ab'}

        def receive(event):
            loop.call_soon_threadsafe(self.events.put_nowait, event)
            if event.value == value('a', 2):
                release.wait(3)

        h = await self.reader.subscribe('vm', receive)
        await h.get_initial_configs()
        await self.reader.change('a', 2)
        await asyncio.wait_for(self.events.get(), 1)
        await self.reader.change('a', 3)
        await self.reader.change('b', 2)
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).config_id, 'b')
        await self.reader.change('a', 4)
        while await asyncio.wait_for(self.reader.reads.get(), 1) != 'b':
            continue
        await asyncio.sleep(.03)
        release.set()
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).value, value('a', 4))

    async def test_offline_recovery_only_emits_diff(self):
        self.reader.rows = {k: value(k, 1) for k in 'abc'}
        h = await self.start()
        original = await h.get_initial_configs()
        await h.close()
        await self.state('READY')
        await self.state('CLOSED')
        self.reader = await self.open()
        self.reader.failure = ConnectionError()
        h = await self.start(refresh=.05)
        restored = await h.get_initial_configs(.5)
        self.assertEqual((restored.source, restored.state), ('CACHE', 'DEGRADED'))
        self.assertEqual(restored.configs, original.configs)
        self.assertEqual(restored.last_full_sync_time, original.last_full_sync_time)
        self.reader.rows = {k: value(k, n) for k, n in [('a', 1), ('b', 2), ('d', 1)]}
        self.reader.failure = None
        await self.state('DEGRADED')
        await self.state('READY')
        events = [await asyncio.wait_for(self.events.get(), 1) for _ in range(3)]
        self.assertEqual({(e.kind, e.config_id) for e in events}, {('DELETE', 'c'), ('UPSERT', 'b'), ('UPSERT', 'd')})

    async def test_empty_manifest_replaces_old_and_rejection_cannot_fallback(self):
        self.reader.rows = {'a': value('a', 1)}
        for source in ('SERVER', 'SERVER', 'CACHE'):
            h = await self.start()
            initial = await h.get_initial_configs(.5)
            self.assertEqual(initial.source, source)
            self.assertEqual(len(initial.configs), len(self.reader.rows))
            await h.close()
            self.reader.rows.clear()
            if not initial.configs:
                self.reader.failure = ConnectionError()
        self.reader.failure = sdk.Refused(403, 'AUTH')
        with self.assertRaises(sdk.Refused):
            await (await self.start()).get_initial_configs(.5)

    async def test_cache_scope_switches_and_damage(self):
        self.reader.rows = {'a': value('a', 1)}
        h = await self.start()
        await h.get_initial_configs()
        await h.close()
        for other in [await self.open(user='different'), *(await self.disabled())]:
            other.failure = ConnectionError()
            with self.assertRaises(asyncio.TimeoutError):
                await (await other.subscribe('vm', self.events.put, timeout=.08)).get_initial_configs()
        body, = [p for p in self.directory.rglob('*') if p.is_file() and p.read_bytes() == value('a', 1).content.encode()]
        self.assertEqual(body.stat().st_mode & 0o077, 0)
        body.write_text(value('a', 2).content)
        self.reader.failure = ConnectionError()
        with self.assertRaises(asyncio.TimeoutError):
            await (await self.start(timeout=.08)).get_initial_configs()

    async def test_failed_persistence_still_delivers_online(self):
        path = self.directory / 'unusable'
        path.touch()
        self.reader = await self.open(sdk.CacheOptions(directory=path))
        self.reader.rows = {'a': value('a', 1)}
        errors = asyncio.Queue()
        h = await self.start(on_error=errors.put_nowait)
        initial = await h.get_initial_configs()
        self.assertEqual(initial.source, 'SERVER')
        self.assertEqual(initial.configs[0].content, value('a', 1).content)
        self.assertEqual(errors.get_nowait().stage, 'PERSIST')

    async def disabled(self):
        return [await self.open(sdk.CacheOptions(directory=self.directory, **opts)) for opts in
                ({'enabled': False}, {'allow_offline_startup': False}, {'max_age': .0001})]


    async def test_duplicate_does_not_interrupt_backoff_but_new_digest_does(self):
        self.reader.rows = {'a': value('a', 1)}

        async def reject(event):
            await self.events.put(event)
            if event.value == value('a', 2):
                raise RuntimeError()

        h = await self.reader.subscribe('vm', reject, refresh=.02)
        await h.get_initial_configs()
        await self.reader.change('a', 2)
        await asyncio.wait_for(self.events.get(), 1)
        await self.reader.change('a', 2)
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.events.get(), .1)
        await self.reader.change('a', 3)
        self.assertEqual((await asyncio.wait_for(self.events.get(), .5)).value, value('a', 3))
