import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from miki_duplex.room.avatar import RulePolicy
from miki_duplex.room.events import LIMIT, Destination, RoomEvents
from miki_duplex.runtime.tasks import Receipt, Ref
from miki_duplex.tools.gateway import Principal


class EventsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.local = Mock(publish_data=AsyncMock(), send_text=AsyncMock())
        self.d = Destination("pc", 1)
        self.e = RoomEvents(self.local, Principal("o", "c", 1), lambda: self.d)
        self.addAsyncCleanup(self.e.close)

    async def drain(self):
        await asyncio.sleep(0)
        await asyncio.gather(*self.e.sends)
        return [json.loads(a.args[0]) for a in self.local.publish_data.await_args_list]

    def snapshot(self, who="pc", payload=""):
        return json.loads(self.e.snapshot(SimpleNamespace(caller_identity=who, payload=payload)))

    async def test_snapshot_and_sequence(self):
        ref = Ref("q", "id", 2)
        self.e.update_media(True, "TR_x")
        self.e.update_task(Receipt(ref, "ready"))
        self.e.delivery(ref, "pending")
        self.e.delivery(Ref("q", "old", 1), "finished")
        self.assertFalse(self.snapshot("candidate"))
        self.assertFalse(self.snapshot(payload="试" * LIMIT))
        a = self.snapshot()
        self.assertEqual(a["task_seq"], 2)
        self.assertEqual(a["media"]["media_seq"], 1)
        self.assertEqual(
            a["tasks"],
            [
                {
                    "query_ref": "q",
                    "task_id": "id",
                    "version": 2,
                    "state": "succeeded",
                    "delivery": "pending",
                }
            ],
        )
        self.assertEqual(a, self.snapshot())
        await self.drain()
        for call in self.local.publish_data.await_args_list:
            self.assertEqual(call.kwargs["destination_identities"], ["pc"])

    async def test_change_between_schedule_and_send(self):
        self.e.user_text(1, "不应发出", 1)
        self.e.update_media(True)
        self.d = Destination("new", 2)
        self.assertFalse(await self.drain())
        self.local.send_text.assert_not_awaited()
        self.d = Destination("", 2)
        self.e.publish("task.updated")
        self.assertFalse(self.snapshot(""))
        self.assertFalse(await self.drain())

    async def test_caption_and_cancellation(self):
        self.e.user_start(1, 1)
        self.e.user_text(1, "我拿到 offer 了", 1)
        self.e.speech_start("abc", 1)
        self.e.spoken_text("old", "不应展示")
        self.e.spoken_text("abc", "太棒了，恭喜你！")
        self.e.spoken_text("abc", "太棒了！")
        data = await self.drain()
        cues = [r for r in data if r["type"] == "avatar.cue"]
        self.assertEqual(len(cues), 1)
        self.assertEqual(cues[0]["gesture"], "nod")
        self.assertGreater(cues[0]["ttl_ms"], 0)
        self.assertEqual(self.local.send_text.await_count, 3)
        self.e.speech_end("abc", "interrupted")
        self.e.spoken_text("abc", "过期")
        self.assertEqual((await self.drain())[-2]["type"], "avatar.cancel")
        self.assertEqual(self.local.send_text.await_count, 3)

    async def test_large_snapshot(self):
        self.d = None
        for i in range(220):
            self.e.update_task(Receipt(Ref(str(i), "x" * 32, 1), "expired"))
        self.e.update_task(Receipt(Ref("running", "x", 2), "running"))
        self.d = Destination("pc", 2)
        a = self.snapshot()
        self.assertTrue(a["truncated"])
        self.assertEqual(a["tasks"][0]["state"], "running")

    def test_rules(self):
        rule = RulePolicy()
        self.assertEqual(rule.decide("turn", "我拿到 offer 了"), "smile")
        for txt in [
            "我没拿到offer",
            "朋友拿到offer了",
            "太好了，又被拒了",
            "嗯嗯",
            "等一下，改查周四",
        ]:
            self.assertIsNone(rule.decide("turn", txt))
            self.assertIsNone(rule.decide("utterance", txt))

    async def test_late_callbacks_and_control_priority(self):
        self.e.update_task(Receipt(Ref("q", "new", 2), "ready"))
        self.e.update_task(Receipt(Ref("q", "old", 1), "running"))
        self.assertEqual(self.snapshot()["task_seq"], 1)
        self.e.update_media(True, "TR_old")
        self.e.reset()
        self.d = Destination("new", 2)
        self.e.speech_start("late", 1)
        self.assertIsNone(self.e.speech_id)
        self.assertFalse(self.snapshot("new")["media"]["input_subscribed"])
        for _ in range(55):
            self.e.user_text(1, "text", 2)
        self.e.update_media(True)
        self.e.publish("avatar.cancel")
        await asyncio.gather(*self.e.sends, return_exceptions=True)
        self.assertEqual(self.local.publish_data.await_count, 2)
