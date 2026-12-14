import asyncio
import tempfile
import unittest
from pathlib import Path

import csc_sdk as sdk
from sdk_fixture import Remote, value


class Acquisition(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.reader = Remote(sdk.CacheOptions(directory=self.directory))
        await self.reader.__aenter__()
        self.addAsyncCleanup(self.reader.close)
        self.events = asyncio.Queue()
        self.states = asyncio.Queue()
        self.reader.rows = {'a': value('a', 1)}

    async def subscribe(self, timeout=1):
        return await self.reader.subscribe('vm', self.events.put, refresh=.025, timeout=timeout,
                                           on_status=self.states.put_nowait)

    async def state(self, expected):
        status = await asyncio.wait_for(self.states.get(), 1)
        self.assertEqual(status.state, expected)
        return status

    async def test_unclaimed_initial_result_rejected_immediately_on_denial(self):
        h = await self.subscribe()
        await self.state('READY')
        self.reader.denied = 'a'
        await self.state('FAILED')
        with self.assertRaises(sdk.Refused):
            await h.get_initial_configs()
        self.assertTrue(self.events.empty())

    async def test_permission_recovery_never_releases_revoked_initial_contents(self):
        h = await self.subscribe()
        await self.state('READY')
        self.reader.denied = 'a'
        await self.state('FAILED')
        self.reader.rows['a'] = value('a', 2)
        self.reader.denied = None
        await self.state('READY')
        with self.assertRaises(sdk.Refused):
            await h.get_initial_configs()
        self.assertTrue(self.events.empty())

    async def test_late_first_call_times_out_then_explicit_acquisition_releases_deltas(self):
        self.reader.failure = ConnectionError()
        h = await self.subscribe(timeout=.06)
        await self.state('DEGRADED')
        await asyncio.sleep(.09)
        self.reader.failure = None
        await self.state('READY')
        await self.reader.change('a', 2)
        with self.assertRaises(asyncio.TimeoutError):
            await h.get_initial_configs(10)
        self.assertTrue(self.events.empty())
        result = await h.get_initial_configs()
        self.assertEqual(result.configs[0].content, value('a', 1).content)
        self.assertEqual((await asyncio.wait_for(self.events.get(), 1)).value, value('a', 2))

    async def test_waiter_can_acquire_after_deadline_without_restarting_budget(self):
        self.reader.failure = ConnectionError()
        h = await self.subscribe(timeout=.06)
        await self.state('DEGRADED')
        with self.assertRaises(asyncio.TimeoutError):
            await h.get_initial_configs()
        with self.assertRaises(asyncio.TimeoutError):
            await h.get_initial_configs(10)
        self.reader.failure = None
        await self.state('READY')
        result = await h.get_initial_configs()
        self.assertEqual(result.configs[0].content, value('a', 1).content)

    async def test_listed_but_denied_member_cannot_starve_new_readable_members(self):
        h = await self.subscribe()
        initial = await h.get_initial_configs()
        await self.state('READY')
        self.reader.denied = 'a'
        await self.state('FAILED')
        self.reader.rows['b'] = value('b', 2)
        event = await asyncio.wait_for(self.events.get(), .5)
        self.assertEqual((event.kind, event.config_id), ('UPSERT', 'b'))
        self.assertTrue(self.events.empty())
        self.assertEqual(h.status().state, 'FAILED')
        self.assertEqual(h.status().last_full_sync_time, initial.last_full_sync_time)
        self.assertFalse(list(self.directory.rglob('*.json')))
        self.reader.denied = None
        await self.state('READY')
        self.assertTrue(self.events.empty())
