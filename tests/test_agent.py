import asyncio
import json
import os
import unittest
from unittest.mock import AsyncMock, Mock

import aiohttp
from livekit.agents import llm
from livekit.agents.voice.avatar import AudioSegmentEnd, QueueAudioOutput
from livekit.plugins import silero

from miki_duplex.adapters.models import Models
from miki_duplex.config import Aliases
from miki_duplex.room.captions import synchronize
from miki_duplex.room.events import Destination, RoomEvents
from miki_duplex.runtime.agent import MikiAgent, make_session
from miki_duplex.runtime.listening import acknowledgement
from miki_duplex.tools.gateway import Principal
from tests.model_gateway import Gateway
from tests.test_tasks import fetch


class AgentTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.vad = silero.VAD.load(min_silence_duration=0.25)

    async def asyncSetUp(self):
        self.g = Gateway()
        self.m = Models(await self.g.open(), "local-test", Aliases())
        self.addAsyncCleanup(self.g.server.close)
        self.addAsyncCleanup(self.m.close)
        self.http = aiohttp.ClientSession()
        self.addAsyncCleanup(self.http.close)
        self.local = Mock(publish_data=AsyncMock(), send_text=AsyncMock())
        self.dest = Destination("pc", 1)
        self.events = RoomEvents(self.local, Principal("o", "c", 1), lambda: self.dest)
        self.addAsyncCleanup(self.events.close)
        self.session = make_session(self.m, self.vad)
        self.output = QueueAudioOutput()
        self.session.output.audio = self.output
        self.source = (1, "TR1")
        self.a = MikiAgent(
            self.m,
            self.session,
            self.vad,
            self.events,
            self.http,
            "Asia/Shanghai",
            1,
            lambda: True,
            lambda: self.source,
            lambda: True,
        )
        self.a.gateway._get = AsyncMock(side_effect=fetch)
        self.addAsyncCleanup(self.session.aclose)
        self.addAsyncCleanup(self.a.shutdown)
        await self.session.start(self.a, session_host=False, record=False)
        sync = synchronize(self.session, self.events, lambda: True)
        self.addAsyncCleanup(sync.aclose)
        sync.audio_output.on("playback_started", self.a.playback)

        async def play():
            async for v in self.output:
                if isinstance(v, AudioSegmentEnd):
                    self.output.notify_playback_finished(0.5, v.interrupted)

        self.player = asyncio.create_task(play())
        self.addCleanup(self.player.cancel)

    async def test_failed_speech_does_not_replace_snapshot(self):
        self.a._ended("last", "interrupted")
        self.a._ended("next", "failed")
        self.assertEqual(self.a.checkpoint.boundary, ("last", "interrupted"))

    async def ask(self, text, tool=None, *, wait_queries=True):
        self.g.tool = tool
        self.a.finalized.append(self.a.turns.start(1))
        await self.a.on_user_turn_completed(
            llm.ChatContext(), llm.ChatMessage(role="user", content=[text])
        )
        async with asyncio.timeout(8):
            await self.session.generate_reply(user_input=text)
            await asyncio.sleep(0.03)
            while self.a.turns.foreground or (wait_queries and self.a.registry.runners):
                await asyncio.sleep(0.01)
        self.assertFalse(self.a.turns.unsettled)

    def audio(self):
        return "".join(d.get("text", "") for d in self.g.synth)

    async def test_time_tool_is_single_reply(self):
        await self.ask("星期几", ("get_datetime", "{}"))
        self.assertEqual(len(self.g.chats), 1)
        self.assertIn("星期", self.audio())
        self.assertEqual(sum(d["type"] == "start" for d in self.g.synth), 1)

    async def test_weather_then_replay_and_revoke(self):
        await self.ask("杭州天气", ("get_city_forecast", '{"city":"杭州"}'))
        self.assertIn("10到20", self.audio())
        self.assertEqual(self.a.gateway._get.await_count, 2)
        self.assertNotIn("10到20", str(self.session.history.items))
        self.assertNotIn("10到20", str(self.a.checkpoint.read().items))
        replay = ("manage_forecast", '{"action":"replay","query_ref":"q1","base_version":1}')
        await self.ask("再说一遍", replay)
        self.assertEqual(self.audio().count("10到20"), 2)
        self.a.gateway.revoke()
        await self.ask("再说一遍", replay)
        self.assertEqual(self.audio().count("10到20"), 2)
        self.assertNotIn("10到20", json.dumps(self.g.chats, ensure_ascii=False))
        self.assertEqual(self.a.gateway._get.await_count, 2)

    async def test_slow_forecast_then_time_and_revision(self):
        started = asyncio.Event()
        stale = asyncio.Event()

        async def delayed(url, params):
            if "daily" in params and not started.is_set():
                started.set()
                try:
                    await stale.wait()
                except asyncio.CancelledError:
                    await stale.wait()
                response = await fetch(url, params)
                response["daily"]["temperature_2m_max"] = [33]
                return response
            return await fetch(url, params)

        self.a.gateway._get.side_effect = delayed
        await self.ask(
            "杭州周五天气",
            ("get_city_forecast", '{"city":"杭州","dates":["周五"]}'),
            wait_queries=False,
        )
        self.assertTrue(started.is_set())

        async def finish_old():
            await asyncio.sleep(float(os.getenv("MIKI_TEST_DELAY", "0")))
            if os.getenv("MIKI_TEST_DELAY"):
                stale.set()

        timer = asyncio.create_task(finish_old())
        try:
            await self.ask("今天星期几", ("get_datetime", "{}"), wait_queries=False)
            self.assertIn("星期", self.audio())
            self.assertFalse(stale.is_set())
            await self.ask(
                "改成周四",
                ("get_city_forecast", '{"query_ref":"q1","base_version":1,"dates":["周四"]}'),
                wait_queries=False,
            )
            self.assertEqual(self.a.registry.current["q1"].ref.version, 2)
            await timer
        finally:
            stale.set()
            timer.cancel()
        await asyncio.gather(*self.a.registry.runners.values(), return_exceptions=True)
        self.assertNotIn("33摄氏度", self.audio())
        self.assertEqual(self.audio().count("10到20"), 1)

    async def test_normal_reply(self):
        await self.ask("你好")
        self.assertEqual(self.audio(), "你好！")
        self.assertIn("你好！", str(self.session.history.items))
        self.assertIn("你好！", str(self.a.checkpoint.read().items))
        self.assertEqual(self.a.checkpoint.boundary[1], "finished")
        self.assertTrue(self.local.send_text.await_count)

    async def test_untrusted_fields(self):
        await self.ask("杭州天气", ("get_city_forecast", '{"city":"杭州","owner_id":"bad"}'))
        self.a.gateway._get.assert_not_awaited()


class ListeningTest(unittest.TestCase):
    def test_ack(self):
        self.assertTrue(acknowledgement("嗯嗯。", 0.22, True, True))
        for text in ("嗯？", "嗯等一下", "停", "嗯嗯嗯"):
            self.assertFalse(acknowledgement(text, 0.2, True, True))
        self.assertFalse(acknowledgement("嗯", 0.4, True, True))
        self.assertFalse(acknowledgement("嗯", 0.2, True, False))
        self.assertFalse(acknowledgement("嗯", 0.2, False, True))


class SourceTest(unittest.IsolatedAsyncioTestCase):
    async def test_change_track_drops_mid_segment_and_stop(self):
        from types import SimpleNamespace

        from livekit.agents import stt, vad

        from miki_duplex.runtime.tasks import TaskRegistry
        from miki_duplex.runtime.turns import TurnController
        from tests.test_tools import gateway

        class Detector:
            def __init__(self):
                self.q = asyncio.Queue()

            def push_frame(self, f):
                self.q.put_nowait(SimpleNamespace(type=vad.VADEventType.START_OF_SPEECH))
                if f.last:
                    self.q.put_nowait(
                        SimpleNamespace(
                            type=vad.VADEventType.END_OF_SPEECH, frames=[f], speech_duration=0.2
                        )
                    )

            def end_input(self):
                self.q.put_nowait(None)

            async def aclose(self):
                pass

            async def __aiter__(self):
                while e := await self.q.get():
                    yield e

        a = Mock()
        a.turns = TurnController(TaskRegistry(gateway()), 1, Mock(), lambda: True)
        a.detector.stream.side_effect = Detector
        a.models.recognize = AsyncMock(
            return_value=stt.SpeechEvent(
                type=stt.SpeechEventType.FINAL_TRANSCRIPT,
                alternatives=[stt.SpeechData(text="停", language="zh")],
            )
        )

        async def frames():
            for track in ("old", "new"):
                a.source.return_value = (1, track)
                yield SimpleNamespace(userdata={"miki_source": (1, track)}, last=track == "new")
                await asyncio.sleep(0.01)

        self.assertFalse([v async for v in MikiAgent.stt_node(a, frames(), None)])
        self.assertEqual(a.turns.sequence, 2)
        self.assertFalse(a.turns.unsettled)
        a.front.interrupt.assert_called_once()
        self.assertEqual(a.models.recognize.await_count, 1)
        self.assertEqual(a.models.recognize.await_args.args[1].track_sid, "new")
