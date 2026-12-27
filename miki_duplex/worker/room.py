import asyncio
import logging
from contextlib import AsyncExitStack
from time import monotonic
from uuid import uuid4

from livekit import rtc
from livekit.agents import room_io

from ..room.captions import synchronize
from ..room.events import Destination, RoomEvents
from ..runtime.agent import MikiAgent, make_session
from ..tools.gateway import Principal
from .control import Control, Denied
from .media import Microphone, restrict


class RoomJob:
    def __init__(self, room, control: Control, models, vad, http, grant, call_id):
        self.room = room
        self.control = control
        self.local = room.local_participant
        self.changed = asyncio.Event()
        self.frozen = False
        self.started = False
        self.reconnecting = False
        self.output_sid = ""
        self.last_media = None
        self.last_output = ""
        self.track_name = "roomio_audio"
        self.refresh_output = False
        self.mic = None
        self.retired = set()
        self.checked = set()
        self.absent_since = monotonic()
        self.sync = None
        self.closed = False
        self.events = RoomEvents(
            self.local, Principal(grant["owner_id"], call_id, grant["lease_epoch"]), self.recipient
        )
        self.session = make_session(models, vad)
        self.agent = MikiAgent(
            models,
            self.session,
            vad,
            self.events,
            http,
            grant["timezone"],
            self.binding.binding_epoch,
            control.active,
            self.source,
            self.can_hear,
        )
        self.session.on("close", lambda _: None if self.closed else self.control.closed.set())
        for event in (
            "participant_connected",
            "track_published",
            "track_subscribed",
            "track_muted",
            "track_unmuted",
            "track_unpublished",
            "track_unsubscribed",
            "local_track_republished",
            "local_track_unpublished",
        ):
            room.on(event, self._wake)
        room.on("participant_disconnected", self._left)
        room.on("local_track_subscribed", self._subscribed)
        room.on("reconnecting", self._reconnecting)
        room.on("reconnected", self._reconnected)
        room.on("disconnected", lambda *_: self.control.closed.set())

    @property
    def binding(self):
        return self.control.binding

    def _wake(self, *_):
        self.changed.set()

    def _reset_media(self):
        self.events.reset()
        self.refresh_output = self.refresh_output or bool(self.output_sid)
        self.output_sid = ""
        self.last_media = None
        self.last_output = ""

    async def _republish(self):
        self.output_sid = ""
        self.refresh_output = False
        self.track_name = f"miki-{self.binding.binding_epoch}-{uuid4().hex}"
        async with asyncio.timeout(3):
            await self.session.room_io.audio_output.set_track_name(self.track_name)

    def _left(self, participant):
        logging.getLogger(__name__).info(
            "Participant disconnected; current=%s", participant.identity == self.binding.identity
        )
        self.checked.discard(participant.identity)
        if participant.identity == self.binding.identity:
            self._reset_media()
            self.absent_since = monotonic()
        self.changed.set()

    def _subscribed(self, track):
        # The subscription event itself has no subscriber identity. The ACL admits one.
        if track and track.name == self.track_name:
            self.refresh_output = False
            self.output_sid = track.sid
            self.changed.set()

    def _reconnecting(self, *_):
        self.reconnecting = True
        self._reset_media()
        self.changed.set()

    def _reconnected(self, *_):
        self.reconnecting = False
        restrict(self.local, None if self.frozen else self.binding.identity)
        self.changed.set()

    def recipient(self):
        if (
            self.started
            and not self.frozen
            and not self.reconnecting
            and self.control.active()
            and self.binding.identity in self.room.remote_participants
        ):
            return self.binding
        return None

    def can_hear(self):
        return bool(
            self.recipient()
            and self.output_sid
            and self.output_sid in self.local.track_publications
        )

    def source(self):
        if self.recipient() and self.mic:
            peer = self.room.remote_participants[self.binding.identity]
            pub = peer.track_publications.get(self.mic.stamp[1])
            if (
                pub
                and pub.track
                and not pub.muted
                and self.mic.stamp[0] == self.binding.binding_epoch
            ):
                return self.mic.stamp
        return None

    async def _stop_mic(self):
        if self.mic:
            previous, self.mic = self.mic, None
            self.session.input.audio = None
            self.agent.reset_input()
            await previous.close()

    async def _media(self):
        # Some reconnects keep the publication but never emit another subscription event.
        if self.recipient() and self.refresh_output:
            await self._republish()
        peer = (
            self.room.remote_participants.get(self.binding.identity) if self.recipient() else None
        )
        pubs = list(peer.track_publications.values()) if peer else []
        selected = next(
            (
                pub
                for pub in reversed(pubs)
                if pub.source == rtc.TrackSource.SOURCE_MICROPHONE and not pub.muted
            ),
            None,
        )
        for participant in self.room.remote_participants.values():
            for pub in participant.track_publications.values():
                if pub is selected:
                    if not pub.track:
                        pub.set_subscribed(True)
                elif pub.track:
                    pub.set_subscribed(False)
        sid = selected.sid if selected and selected.track and not selected.muted else ""
        if self.mic and (sid != self.mic.stamp[1] or not self.source()):
            await self._stop_mic()
        if sid and not self.mic and self.recipient():
            self.mic = Microphone(selected.track, (self.binding.binding_epoch, sid), self.source)
            self.session.input.audio = self.mic
        source = self.source()
        state = (self.can_hear(), source[1] if source else "")
        if self.recipient() and (state != self.last_media or self.output_sid != self.last_output):
            self.events.update_media(*state)
            self.last_media = state
            self.last_output = self.output_sid
        self.agent.turns.pump()

    async def _handoff(self, identity):
        reply = await self.control.request("verify", identity=identity)
        if reply["status"] == "close":
            raise Denied("retired participant")
        if reply["status"] != "prepare" or identity not in self.room.remote_participants:
            return
        logging.getLogger(__name__).info("Handoff preparing")
        old = self.binding
        previous = self.room.remote_participants.get(old.identity)
        self.events.publish("call.handoff", phase="preparing")
        await asyncio.sleep(0)
        self.frozen = True
        self.agent.turns.freeze()
        self._reset_media()
        self.session.output.audio.clear_buffer()
        restrict(self.local, None)
        await self._stop_mic()
        result = await self.control.request("begin", identity=identity)
        if result["status"] == "abort":
            restrict(self.local, old.identity)
            if self.refresh_output:
                await self._republish()
        else:
            # RoomService can see removal before the SDK receives participant_disconnected.
            logging.getLogger(__name__).info("Handoff isolated by controller")
            async with asyncio.timeout(6):
                while previous and self.room.remote_participants.get(old.identity) is previous:
                    self.changed.clear()
                    await self.changed.wait()
            if result["status"] != "isolated" or old.identity in self.room.remote_participants:
                raise Denied("old device not isolated")
            logging.getLogger(__name__).info("Handoff old device removed")
            self.retired.add(old.identity)
            await self.session.interrupt(force=True)
            self.agent.turns.change_binding(old.binding_epoch + 1)
            self.agent.reset_input()
            hid = result["handoff_id"]
            state = await self.control.request("commit", handoff_id=hid)
            new = Destination(**state["binding"])
            if new != Destination(identity, old.binding_epoch + 1):
                raise Denied("binding conflict")
            self.control.binding = new
            self.session.room_io.set_participant(identity)
            # The initial publish holds the SDK lock until its first subscriber.
            if self.session.room_io.audio_output.subscribed.done():
                await self._republish()
            logging.getLogger(__name__).info("Handoff new track published")
            restrict(self.local, identity)
            active = await self.control.request("activate", handoff_id=hid)
            if active["phase"] != "active" or active["binding"] != state["binding"]:
                raise Denied("activation conflict")
            if self.retired.intersection(self.room.remote_participants):
                raise Denied("old device returned")
        self.frozen = False
        self.agent.turns.resume()
        self.changed.set()

    async def run(self):
        self.control.require()
        restrict(self.local, self.binding.identity)
        options = room_io.RoomOptions(
            participant_identity=self.binding.identity,
            close_on_disconnect=False,
            audio_input=False,
            text_input=False,
            text_output=False,
        )
        await self.session.start(
            self.agent, room=self.room, room_options=options, session_host=False, record=False
        )
        self.sync = synchronize(self.session, self.events, self.can_hear)
        self.sync.audio_output.on("playback_started", self.agent.playback)
        self.started = True
        while self.control.active():
            self.changed.clear()
            if self.retired.intersection(self.room.remote_participants):
                raise Denied("retired device returned")
            for identity in list(self.room.remote_participants):
                if identity != self.binding.identity and identity not in self.checked:
                    self.checked.add(identity)
                    await self._handoff(identity)
            if self.binding.identity in self.room.remote_participants:
                self.absent_since = monotonic()
            elif monotonic() - self.absent_since >= 30:
                return
            await self._media()
            try:
                await asyncio.wait_for(self.changed.wait(), 5)
            except TimeoutError:
                pass

    async def close(self):
        if self.closed:
            return
        self.closed = True
        self.started = False
        self.frozen = True
        self.agent.turns.freeze()
        async with AsyncExitStack() as cleanup:
            if self.sync:
                cleanup.push_async_callback(self.sync.aclose)
            cleanup.push_async_callback(self.session.aclose)
            cleanup.push_async_callback(self.events.close)
            cleanup.push_async_callback(self.agent.shutdown)
            cleanup.push_async_callback(self._stop_mic)
            self.events.reset()
            if self.room.isconnected():
                restrict(self.local, None)
            if self.session.output.audio:
                self.session.output.audio.clear_buffer()
