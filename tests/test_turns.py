import asyncio
import unittest
from unittest.mock import Mock
from uuid import uuid4

from miki_duplex.runtime.tasks import TaskRegistry
from miki_duplex.runtime.turns import TurnController
from miki_duplex.tools.weather import ToolError
from tests.test_tasks import fetch
from tests.test_tools import gateway


class Handle:
    def __init__(self):
        self.id = uuid4().hex
        self.interrupted = False

    def exception(self):
        return None

    def interrupt(self, force=True):
        self.interrupted = True

    def add_done_callback(self, fn):
        self.finish = lambda: fn(self)


class TurnsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.g = gateway()
        self.g._get = fetch
        self.r = TaskRegistry(self.g)
        self.say = Mock(side_effect=lambda t: Handle())
        self.t = TurnController(self.r, 1, self.say, lambda: True, ack_window=0.015)
        self.addAsyncCleanup(self.r.close)
        self.g.accepts = self.t.accepts
        self.seq = self.t.start(1)
        self.o = self.t.origin(self.seq, "k")
        self.ref = self.r.submit(self.g.authorize_submit(self.o, {"city": "杭州"})).ref
        await asyncio.wait_for(self.r.take(), 1)

    def speaking(self):
        return next(iter(self.t.foreground.values())).handle

    async def test_late_end_and_independent_acks(self):
        self.t.offer(self.ref)
        normal = Handle()
        self.t.track(normal, 1, (self.seq,))
        a = self.t.start(1)
        self.t.filtered_ack(a, 1)
        b = self.t.start(1)
        self.t.filtered_ack(b, 1)
        self.assertEqual(len(self.t.windows), 2)
        normal.finish()
        c = self.t.start(1)
        await asyncio.sleep(0.04)
        self.assertEqual(list(self.t.unsettled), [c])
        self.say.assert_not_called()
        self.t.settle((c,), 1)
        self.t.offer(self.ref)
        self.say.assert_called_once()
        self.speaking().finish()
        self.assertEqual(self.t.delivery[self.ref], "finished")

    async def test_explicit_replay_consumes_auto(self):
        self.t.replay(self.o, "q1", 1)
        self.t.offer(self.ref)
        self.t.settle((self.seq,), 1)
        h = self.speaking()
        h.interrupt()
        h.finish()
        self.t.offer(self.ref)
        self.say.assert_called_once()
        seq = self.t.start(1)
        self.t.replay(self.t.origin(seq, "again"), "q1", 1)
        self.t.settle((seq,), 1)
        self.assertEqual(self.say.call_count, 2)
        self.g.revoke()
        self.assertTrue(self.speaking().interrupted)
        with self.assertRaises(ToolError):
            self.t.replay(self.t.origin(self.t.start(1), "deny"), "q1", 1)

    async def test_handoff_before_and_after_submission(self):
        self.t.freeze()
        self.t.offer(self.ref)
        self.t.change_binding(2)
        self.say.assert_not_called()
        self.t.resume()
        self.say.assert_called_once()
        old = self.speaking()
        self.t.change_binding(3)
        self.assertTrue(old.interrupted)
        self.t.resume()
        seq = self.t.start(3)
        old.finish()
        self.t.settle((seq,), 2)
        self.assertIn(seq, self.t.unsettled)
        self.t.settle((seq,), 3)
        self.t.offer(self.ref)
        self.say.assert_called_once()

    async def test_cancel_targets_only_business(self):
        self.t.offer(self.ref)
        self.t.settle((self.seq,), 1)
        business = self.speaking()
        unrelated = Handle()
        self.t.track(unrelated, 1)
        self.r.cancel(self.t.origin(self.t.start(1), "cancel"), "q1", 1)
        self.assertFalse(unrelated.interrupted)
        self.assertTrue(business.interrupted)
        self.assertFalse(self.t.pending)

    async def test_sync_submission_exception(self):
        self.say.side_effect = RuntimeError("session ended")
        self.t.offer(self.ref)
        self.t.hold = True
        self.t.settle((self.seq,), 1)
        self.say.assert_not_called()
        self.t.hold = False
        self.t.pump()
        self.t.offer(self.ref)
        self.say.assert_called_once()
        self.assertEqual(self.t.delivery[self.ref], "failed")

    async def test_late_track_after_handoff(self):
        self.t.replay(self.o, "q1", 1)
        self.t.change_binding(2)
        self.t.resume()
        old = Handle()
        self.t.track(old, 1, (self.seq,))
        self.assertTrue(old.interrupted)
        self.assertFalse(self.t.foreground)
        self.say.assert_not_called()

    async def test_submit_failure_preserves_other_pending(self):
        ref = self.r.submit(
            self.g.authorize_submit(self.t.origin(self.seq, "2"), {"city": "上海"})
        ).ref
        await self.r.take()
        self.say.side_effect = RuntimeError("failed")
        self.t.offer(self.ref)
        self.t.offer(ref)
        self.t.settle((self.seq,), 1)
        self.assertIn(ref, self.t.pending)
