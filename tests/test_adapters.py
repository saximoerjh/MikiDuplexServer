import asyncio
import unittest

from livekit import rtc
from livekit.agents import APIError, llm

from miki_duplex.adapters.models import Models, Segment
from miki_duplex.config import Aliases
from tests.model_gateway import Gateway


class AdapterTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.g = Gateway()
        self.m = Models(await self.g.open(), "local-test", Aliases())
        self.addAsyncCleanup(self.g.server.close)
        self.addAsyncCleanup(self.m.close)

    async def test_model_kinds_health(self):
        await self.m.check()
        self.g.health["voice"] = "loading"
        with self.assertRaises(RuntimeError):
            await self.m.check()
        with self.assertRaises(ValueError):
            Aliases(tts="ears")

    async def test_recognition_source(self):
        source = Segment(1, "track", 8, "request")
        frames = [rtc.AudioFrame.create(16000, 1, 320)]
        event = await self.m.recognize(frames, source, lambda s: s == source)
        self.assertEqual(event.request_id, "request")
        self.assertEqual(self.g.asr, [("ears", b"RIFF")])
        self.assertIsNone(await self.m.recognize(frames, source, lambda _: False))
        valid = iter([True, False])
        self.assertIsNone(await self.m.recognize(frames, source, lambda _: next(valid)))

    async def test_sse_and_tool_arguments(self):
        ctx = llm.ChatContext()
        ctx.add_message(role="user", content="你好")
        parts = [c.delta.content async for c in self.m.chat(ctx, []) if c.delta and c.delta.content]
        self.assertEqual("".join(parts), self.g.reply)
        self.g.tool = ("weather", '{"city":"杭州"}')
        chunks = [c async for c in self.m.chat(ctx, []) if c.delta and c.delta.tool_calls]
        self.assertEqual(chunks[0].delta.tool_calls[0].arguments, self.g.tool[1])
        self.assertEqual(self.g.chats[0]["model"], "chat")
        self.g.broken = True
        self.assertFalse([c async for c in self.m.chat(ctx, []) if c.delta and c.delta.tool_calls])
        self.g.broken = False
        self.g.tool = ("weather", '{"city":')
        with self.assertRaises(APIError):
            async for _ in self.m.chat(ctx, []):
                pass

    async def synthesize(self):
        async with self.m.tts.stream() as stream:
            stream.push_text("第一句，")
            stream.push_text("第二句。")
            stream.end_input()
            return [part.frame async for part in stream]

    async def test_pcm(self):
        frames = await self.synthesize()
        self.assertEqual(sum(f.samples_per_channel for f in frames), 12000)
        self.assertEqual([m["type"] for m in self.g.synth], ["start", "append", "finish"])
        self.assertEqual(self.g.synth[0]["model"], "voice")

    async def test_cancel_then_new_socket(self):
        self.g.block = True
        pending = asyncio.create_task(self.synthesize())
        await asyncio.wait_for(self.g.start.wait(), 3)
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        await asyncio.wait_for(self.g.cancel.wait(), 3)
        self.g.block = False
        self.assertTrue(await self.synthesize())
        self.assertNotEqual(self.g.synth[0]["id"], self.g.synth[-1]["id"])

    async def test_no_retry_on_disconnect(self):
        self.g.drop = True
        with self.assertRaises(APIError):
            await self.synthesize()
        self.assertEqual(len(self.g.synth), 1)

    async def test_multiple_segments_and_synthesize(self):
        for text in ("甲。", "乙。"):
            async with self.m.tts.stream() as s:
                s.push_text(text)
                s.end_input()
                self.assertEqual(sum([v.frame.samples_per_channel async for v in s]), 12000)
        async with self.m.tts.synthesize("丙。") as stream:
            self.assertTrue([v async for v in stream])
        self.assertEqual(
            [d["text"] for d in self.g.synth if d["type"] == "start"], ["甲。", "乙。", "丙。"]
        )

    async def test_timeout_ignores_caller_retries(self):
        from livekit.agents import APIConnectOptions

        self.g.block = True
        with self.assertRaises(APIError):
            async with self.m.tts.stream(
                conn_options=APIConnectOptions(max_retry=2, timeout=0.08)
            ) as s:
                s.push_text("测试")
                s.end_input()
                async for _ in s:
                    pass
        self.assertEqual(len([m for m in self.g.synth if m["type"] == "start"]), 1)
