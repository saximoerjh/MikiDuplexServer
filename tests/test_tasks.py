import asyncio
import unittest
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import aiohttp

from miki_duplex.runtime.tasks import TaskRegistry
from miki_duplex.tools.weather import ToolError
from tests.test_tools import PLACE, forecast, gateway, origin


async def fetch(url, p):
    return {"results": [dict(PLACE, name=p["name"])]} if "name" in p else forecast(p)


class TaskTest(unittest.IsolatedAsyncioTestCase):
    def setup_registry(self, **options):
        self.g = gateway()
        self.g._get = AsyncMock(side_effect=fetch)
        self.r = TaskRegistry(self.g, **options)
        self.addAsyncCleanup(self.r.close)

    def cmd(self, key="k", city="杭州", **kw):
        return self.g.authorize_submit(origin(key), dict(city=city, **kw))

    async def take(self):
        return self.r.lookup(await asyncio.wait_for(self.r.take(), 1))

    async def test_receipts_and_replay(self):
        self.setup_registry()
        cmd = self.cmd()
        r = self.r.submit(cmd)
        self.assertEqual(self.r.submit(cmd), r)
        with self.assertRaises(ToolError):
            self.r.submit(self.cmd(city="北京"))
        done = await self.take()
        self.assertEqual(self.r.submit(cmd).state, "ready")
        self.assertEqual(self.r.submit(self.cmd("more")).ref, r.ref)
        self.assertEqual(self.g._get.await_count, 2)
        self.r._finish(done, "failed")
        self.assertTrue(self.r.completed.empty())
        done.result = replace(done.result, expires_at=datetime.now(UTC))
        self.assertEqual(self.r.submit(cmd).state, "expired")
        self.assertIsNone(done.result)
        latest = self.r.submit(self.cmd("new"), query_ref="q1", base_version=1, refresh=True)
        self.assertEqual(latest.ref.version, 2)
        self.assertEqual(self.r.submit(cmd).state, "superseded")
        with self.assertRaises(ToolError):
            self.r.submit(self.cmd("old"), query_ref="q1", base_version=1)
        self.assertEqual((await self.take()).ref, latest.ref)
        self.assertEqual(self.g._get.await_count, 4)
        self.g.revoke()
        self.assertIsNone(self.r.lookup(latest.ref))
        with self.assertRaises(ToolError):
            self.r.submit(cmd)

    async def test_revise_while_resolving(self):
        self.setup_registry()
        blocked = asyncio.Event()

        async def lookup(url, p):
            if p.get("name") == "杭州":
                try:
                    await blocked.wait()
                except asyncio.CancelledError:
                    pass
            return await fetch(url, p)

        self.g._get.side_effect = lookup
        old = self.r.submit(self.cmd(dates=["明天"]))
        await asyncio.sleep(0)
        self.assertIn("星期", self.g.get_datetime(origin("quick")))
        new = self.r.submit(
            self.cmd("next", "上海"), query_ref="q1", base_version=1, keep_dates=True
        )
        record = await self.take()
        self.assertEqual(record.ref, new.ref)
        self.assertIn("上海", record.result.speech())
        self.assertEqual(record.command.args.dates, ("明天",))
        self.assertIsNone(self.r.lookup(old.ref))
        self.assertEqual(self.g._get.await_count, 3)
        self.assertEqual(self.r.reserved, 0)

    async def test_confirmed_date_and_handoff(self):
        self.setup_registry()
        self.r.submit(self.cmd(dates=["明天"]))
        a = await self.take()
        self.g.accepts = lambda o: o.binding_epoch == 2
        self.assertTrue(self.r.lookup(a.ref))
        cmd = self.g.authorize_submit(replace(origin("move"), binding_epoch=2), {"city": "上海"})
        self.r.submit(cmd, query_ref="q1", base_version=1, keep_dates=True)
        b = await self.take()
        self.assertEqual(b.command.args.dates, (a.dates[0].isoformat(),))
        with self.assertRaises(ToolError):
            self.r.cancel(origin("cancel"), "q1", 2)

    async def test_cancel_and_busy(self):
        self.setup_registry(parallel=1)
        old = self.r.submit(self.cmd())
        new = self.r.submit(self.cmd("2", "上海"), query_ref="q1", base_version=1)
        self.assertEqual(new.state, "busy")
        self.assertIsNone(self.r.lookup(old.ref))
        self.assertEqual(self.r.reserved, 0)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        self.assertFalse(self.r.runners)
        self.r.submit(self.cmd("3"))
        self.r.cancel(origin("cancel"), "q2", 1)
        self.assertEqual(self.r.reserved, 0)
        self.assertEqual(self.g._get.await_count, 0)

    async def test_late_success_never_overwrites_timeout(self):
        self.setup_registry(timeout=0.02, parallel=1)
        release = asyncio.Event()

        async def slow(*a):
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            return object()

        self.g.execute = slow
        first = self.r.submit(self.cmd())
        done = await self.take()
        self.assertEqual(done.state, "timed_out")
        self.assertEqual(len(self.r.runners), 1)
        self.assertEqual(self.r.submit(self.cmd("2")).state, "busy")
        release.set()
        await self.r.runners[first.ref]
        self.assertEqual(done.state, "timed_out")
        self.assertIsNone(done.result)
        self.assertTrue(self.r.completed.empty())

    async def test_queue_reservation(self):
        self.setup_registry(capacity=1)
        a = self.r.submit(self.cmd())
        await self.r.runners[a.ref]
        self.assertEqual(self.r.submit(self.cmd("other", "北京")).state, "busy")
        self.r.cancel(origin("cancel"), "q1", 1)
        self.assertEqual(self.r.reserved, 1)
        self.assertEqual((await self.take()).state, "cancelled")
        self.assertEqual(self.r.reserved, 0)

    async def test_only_connection_failure_retried(self):
        self.setup_registry()
        self.g._get.side_effect = aiohttp.ClientConnectorError(None, OSError())
        self.r.submit(self.cmd())
        self.assertEqual((await self.take()).state, "failed")
        self.assertEqual(self.g._get.await_count, 2)
        self.g._get.side_effect = TimeoutError()
        self.r.submit(self.cmd("2"))
        self.assertEqual((await self.take()).state, "timed_out")
        self.assertEqual(self.g._get.await_count, 3)

    async def test_reject_full_without_growing_current(self):
        self.setup_registry(parallel=1)
        self.r.submit(self.cmd())
        for i in range(70):
            a = self.cmd(f"more{i}", "上海")
            self.assertEqual(self.r.submit(a).state, "busy")
        self.assertEqual(len(self.r.current), 1)
        await self.take()
        self.assertEqual(self.r.submit(a).state, "busy")
        self.assertEqual(self.r.submit(self.cmd("new", "北京")).state, "running")

    async def test_different_day_is_not_same_today(self):
        self.setup_registry()
        a = self.cmd()
        prev = self.r.submit(a)
        await self.take()
        b = self.cmd("next")
        b = replace(b, origin=replace(b.origin, asked_at=b.origin.asked_at + timedelta(days=1)))
        self.assertNotEqual(self.r.submit(b).ref, prev.ref)
