import asyncio
import json
import unittest
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from livekit import rtc

from miki_duplex.room.events import Destination
from miki_duplex.worker.control import Control, Denied
from miki_duplex.worker.entry import metadata
from miki_duplex.worker.media import Microphone, restrict
from miki_duplex.worker.room import RoomJob


class WorkerTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.c = Control(Mock(), "http://127.0.0.1", "call", "job")
        self.c.binding = Destination("pc", 1)
        self.c.until = monotonic() + 10

    def test_validate_dispatch(self):
        cid = "a" * 32
        job = SimpleNamespace(
            metadata=json.dumps({"call_id": cid, "nonce": "nonce"}),
            room=SimpleNamespace(name="call-" + cid),
            dispatch_id="d",
        )
        self.assertEqual(metadata(job), (cid, "nonce"))
        job.room.name = "wrong"
        with self.assertRaises(ValueError):
            metadata(job)

    async def test_expired_during_renew(self):
        async def response(*_):
            self.c.until = monotonic() - 0.1
            return {"remaining_ttl": 90}

        self.c._post = response
        with self.assertRaises(Denied):
            await self.c.request("renew", request_seq=2)
        self.assertFalse(self.c.active())
        self.assertTrue(self.c.closed.is_set())

    async def test_expiration_without_reply(self):
        self.c.until = monotonic() + 0.025
        await asyncio.wait_for(self.c.maintain(), 1)
        self.assertFalse(self.c.active())

    async def test_claim_and_release(self):
        reply = {
            "remaining_ttl": 14,
            "lease": "lease",
            "lease_epoch": 1,
            "binding": {"identity": "pc", "binding_epoch": 1},
        }
        self.c._post = AsyncMock(side_effect=[TimeoutError(), reply, {}])
        await self.c.claim(
            SimpleNamespace(room=SimpleNamespace(name="room"), dispatch_id="d"), "nonce"
        )
        self.assertGreater(self.c.until, monotonic() + 12)
        await self.c.release()
        await self.c.release()
        self.assertFalse(self.c.active())
        self.assertEqual(self.c._post.await_count, 3)

    async def test_mic_tracks_and_acl(self):
        local = Mock()
        restrict(local, "pc")
        params = local.set_track_subscription_permissions.call_args.kwargs
        self.assertFalse(params["allow_all_participants"])
        self.assertEqual(
            [p.participant_identity for p in params["participant_permissions"]], ["pc"]
        )
        restrict(local, None)
        self.assertFalse(
            local.set_track_subscription_permissions.call_args.kwargs["participant_permissions"]
        )
        with patch("miki_duplex.worker.media.rtc.AudioStream") as stream:
            frame = rtc.AudioFrame.create(16000, 1, 320)
            stream.return_value.__anext__ = AsyncMock(return_value=SimpleNamespace(frame=frame))
            m = Microphone(Mock(), (1, "TR"), lambda: (1, "TR"))
            self.assertEqual((await anext(m)).userdata["miki_source"], (1, "TR"))

    async def test_separate_ready_directions(self):
        job = object.__new__(RoomJob)
        job.control = self.c
        job.frozen = False
        job.reconnecting = False
        job.started = True
        job.mic = None
        pub = SimpleNamespace(track=object(), muted=False)
        peer = SimpleNamespace(track_publications={"TR": pub})
        job.room = SimpleNamespace(remote_participants={"pc": peer})
        job.local = SimpleNamespace(track_publications={"out": object()})
        job.output_sid = "out"
        self.assertTrue(job.can_hear())
        self.assertIsNone(job.source())
        job.mic = SimpleNamespace(stamp=(1, "TR"))
        self.assertEqual(job.source(), (1, "TR"))
        job.frozen = True
        self.assertIsNone(job.source())
        self.assertFalse(job.can_hear())
        self.assertIsNone(job.recipient())
        job.frozen = False
        job.track_name = "miki-2"
        job.output_sid = ""
        job.changed = asyncio.Event()
        job._subscribed(SimpleNamespace(sid="out", name="old"))
        self.assertFalse(job.can_hear())
        pub.muted = True
        self.assertIsNone(job.source())

    async def test_muted_track_never_replaces_new_microphone(self):
        job = object.__new__(RoomJob)
        job.control = self.c
        job.frozen = job.reconnecting = False
        job.started = True
        job.refresh_output = False
        job.last_media = None
        job.last_output = job.output_sid = ""
        job.local = Mock()
        old, new = (
            Mock(source=rtc.TrackSource.SOURCE_MICROPHONE, muted=muted, sid=sid)
            for muted, sid in ((True, "old"), (False, "new"))
        )
        peer = SimpleNamespace(track_publications={"old": old, "new": new})
        job.room = SimpleNamespace(remote_participants={"pc": peer})
        job.mic = Mock(stamp=(1, "new"))
        job.events = Mock()
        job.agent = Mock()
        await job._media()
        await job._media()
        job.events.update_media.assert_called_once_with(False, "new")
        new.set_subscribed.assert_not_called()

    def listening_job(self):
        job = object.__new__(RoomJob)
        job.control = self.c
        job.room = SimpleNamespace(remote_participants={"pc": Mock(track_publications={})})
        job.local = Mock(track_publications={"out": object()})
        job.agent = Mock()
        job.events = Mock()
        job.session = Mock()
        job.session.room_io.audio_output.set_track_name = AsyncMock()
        job.started = True
        job.reconnecting = job.frozen = job.refresh_output = False
        job.track_name = "initial"
        job.last_media = (True, "")
        job.output_sid = job.last_output = "out"
        job.mic = None
        job.changed = asyncio.Event()
        return job

    async def test_reconnect_on_same_sid_reannounces_media_once(self):
        job = self.listening_job()
        job._reconnecting()
        self.assertFalse(job.can_hear())
        job._reconnected()
        job._subscribed(SimpleNamespace(sid="out", name="initial"))
        await job._media()
        await job._media()
        job.events.update_media.assert_called_once_with(True, "")
        job.session.room_io.audio_output.set_track_name.assert_not_awaited()

    async def test_reconnect_without_subscription_needs_fresh_publication(self):
        job = self.listening_job()
        job._reconnecting()
        job._reconnected()
        await job._media()
        await job._media()
        job.session.room_io.audio_output.set_track_name.assert_awaited_once_with(job.track_name)
        job.events.update_media.assert_called_once_with(False, "")
        self.assertFalse(job.can_hear())

    async def test_abort_rechecks_old_binding_and_media(self):
        job = self.listening_job()
        job.room.remote_participants["candidate"] = Mock(track_publications={})
        self.c.request = AsyncMock(side_effect=[{"status": "prepare"}, {"status": "abort"}])
        await job._handoff("candidate")
        self.assertEqual(job.recipient(), Destination("pc", 1))
        job.session.room_io.audio_output.set_track_name.assert_awaited_once_with(job.track_name)
        job._subscribed(SimpleNamespace(sid="out", name="initial"))
        self.assertFalse(job.can_hear())
        job.local.track_publications = {"new": object()}
        job._subscribed(SimpleNamespace(sid="new", name=job.track_name))
        await job._media()
        job.events.update_media.assert_called_once_with(True, "")
        job.agent.turns.resume.assert_called_once()

    async def test_close_even_if_mic_cleanup_fails(self):
        job = object.__new__(RoomJob)
        job.closed = False
        job.agent = Mock(shutdown=AsyncMock())
        job.events = Mock(close=AsyncMock())
        job.session = Mock(aclose=AsyncMock())
        job.room = Mock()
        job.local = Mock()
        job.sync = Mock(aclose=AsyncMock())
        job._stop_mic = AsyncMock(side_effect=RuntimeError())
        with self.assertRaises(RuntimeError):
            await job.close()
        await job.close()
        for fn in (job.agent.shutdown, job.events.close, job.session.aclose, job.sync.aclose):
            fn.assert_awaited_once()
