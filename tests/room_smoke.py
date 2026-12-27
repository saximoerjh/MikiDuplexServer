"""Opt-in loopback test. Starts the real SFU and both application entry points."""

import argparse
import asyncio
import json
import os
import signal
import socket
import sys
import tempfile
import wave
from contextlib import AsyncExitStack, suppress
from pathlib import Path
from secrets import token_urlsafe

import aiohttp
from livekit import rtc

from .model_gateway import Gateway


def port(kind=socket.SOCK_STREAM):
    with socket.socket(type=kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def until(test, description, timeout=25):
    async with asyncio.timeout(timeout):
        while not test():
            await asyncio.sleep(0.1)
    print("PASS", description, flush=True)


async def stop(proc):
    if proc.returncode is None:
        proc.terminate()
        with suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), 4)
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    await proc.wait()


async def launch(stack, env, logs, name, *args):
    log = logs / (name + ".log")
    with log.open("wb") as f:
        proc = await asyncio.create_subprocess_exec(
            *args, env=env, stdout=f, stderr=f, start_new_session=True
        )
    stack.push_async_callback(stop, proc)
    return proc


async def listen(p, process):
    async with asyncio.timeout(100):
        while True:
            if process.returncode is not None:
                raise RuntimeError("process exited before listening")
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", p)
                writer.close()
                await writer.wait_closed()
                return
            except OSError:
                await asyncio.sleep(0.2)


class Desktop:
    def __init__(self):
        self.room = rtc.Room()
        self.events = []
        self.captions = []
        self.packets = []
        self.playing = []
        self.agent = ""
        self.room.on("data_received", self.packet)
        self.room.on("track_subscribed", self.subscribed)
        self.room.register_text_stream_handler("miki.caption", self.caption)

    async def enter(self, ticket):
        self.agent = ticket["agent_identity"]
        await self.room.connect(ticket["url"], ticket["token"])

    def packet(self, packet):
        if (
            packet.topic == "miki.events"
            and packet.participant
            and packet.participant.identity == self.agent
        ):
            self.events.append(json.loads(packet.data))

    def caption(self, reader, identity):
        async def receive():
            if identity == self.agent:
                self.captions.append((reader.info.attributes, await reader.read_all()))

        self.playing.append(asyncio.create_task(receive()))

    def subscribed(self, track, publication, participant):
        if participant.identity != self.agent:
            return

        async def hear():
            audio = rtc.AudioStream(track, sample_rate=16000)
            try:
                async for e in audio:
                    if any(abs(v) > 64 for v in e.frame.data):
                        self.packets.append(track.sid)
            finally:
                await audio.aclose()

        self.playing.append(asyncio.create_task(hear()))

    async def leave(self):
        for t in self.playing:
            t.cancel()
        await asyncio.gather(*self.playing, return_exceptions=True)
        await self.room.disconnect()

    async def snapshot(self):
        body = await self.room.local_participant.perform_rpc(
            destination_identity=self.agent, method="miki.get_state", payload="{}"
        )
        return json.loads(body)

    def ready(self, epoch, sid=None):
        return any(
            e["type"] == "call.state"
            and e["binding_epoch"] == epoch
            and e["output_subscribed"]
            and (sid is None or e["input_track_sid"] == sid)
            for e in self.events
        )

    async def speak(self, path, epoch, interrupt=None):
        local = self.room.local_participant
        local.set_track_subscription_permissions(
            allow_all_participants=False,
            participant_permissions=[
                rtc.ParticipantTrackPermission(participant_identity=self.agent, allow_all=True)
            ],
        )
        audio = rtc.AudioSource(16000, 1)
        track = rtc.LocalAudioTrack.create_audio_track("mic", audio)
        pub = await local.publish_track(
            track, rtc.TrackPublishOptions(source=rtc.TrackSource.SOURCE_MICROPHONE)
        )
        try:
            await until(lambda: self.ready(epoch, pub.sid), "current microphone " + str(epoch), 12)
            if path:
                with wave.open(str(path)) as w:
                    assert (w.getnchannels(), w.getsampwidth(), w.getframerate()) == (1, 2, 16000)
                    pcm = bytes(16000) + w.readframes(16000 * 5) + bytes(32000)

                async def send():
                    for i in range(0, len(pcm), 640):
                        await audio.capture_frame(
                            rtc.AudioFrame(pcm[i : i + 640].ljust(640, b"\0"), 16000, 1, 320)
                        )
                    await audio.wait_for_playout()

                await send()
                await until(lambda: bool(self.packets), "downlink audio " + str(epoch), 15)
                if interrupt:
                    await self.interrupt(peer=interrupt, send=send)
                    return
                await until(
                    lambda: any(a["side"] == "miki" for a, _ in self.captions),
                    "directed captions " + str(epoch),
                    6,
                )
        finally:
            await local.unpublish_track(pub.sid)
            await audio.aclose()

    async def interrupt(self, peer, send):
        starts = [e for e in self.events if e["type"] == "speech.started"]
        assert len(starts) == 1
        uid = starts[0]["utterance_id"]
        # Feed speech to VAD but return an empty transcript to simulate a false alarm.
        peer.text = ""
        await send()
        await until(lambda: len(peer.asr) == 2, "empty transcript after VAD")
        before = len(self.packets)
        await asyncio.sleep(0.35)
        assert len(self.packets) == before, "speech never paused"
        await until(lambda: len(self.packets) > before + 10, "same speech resumed", 5)
        peer.text = "停。"
        await send()
        await until(
            lambda: any(
                e["type"] == "speech.ended"
                and e["state"] == "interrupted"
                and e["utterance_id"] == uid
                for e in self.events
            ),
            "stop interrupted original speech",
            5,
        )
        assert any(a["side"] == "user" and text == "停。" for a, text in self.captions)
        assert len(peer.chats) == 1 and sum(e["type"] == "start" for e in peer.synth) == 1


async def run(opts, logs, stack):
    sfu, control, worker, udp = port(), port(), port(), port(socket.SOCK_DGRAM)
    api_url = f"http://127.0.0.1:{control}"
    key, secret = token_urlsafe(12), token_urlsafe(36)
    tok1, tok2 = token_urlsafe(32), token_urlsafe(32)
    peer = Gateway()
    model_url = await peer.open()
    if opts.local_models:
        model_url = os.environ["MIKI_MODEL_URL"]
        if not model_url.startswith("http://127.0.0.1:"):
            raise ValueError("local gateway must be on loopback")
    stack.push_async_callback(peer.server.close)
    config = {
        "port": sfu,
        "bind_addresses": ["127.0.0.1"],
        "keys": {key: secret},
        "rtc": {
            "node_ip": "127.0.0.1",
            "enable_loopback_candidate": True,
            "tcp_port": 0,
            "udp_port": udp,
            "interfaces": {"includes": ["lo"]},
            "use_external_ip": False,
        },
    }
    env = {
        k: v
        for k, v in os.environ.items()
        if k in ("PATH", "HOME", "LANG", "LD_LIBRARY_PATH", "TMPDIR")
    }
    env.update(
        PYTHONUNBUFFERED="1",
        NO_PROXY="127.0.0.1,localhost",
        MIKI_API_PORT=str(control),
        MIKI_CONTROL_URL=api_url,
        MIKI_WORKER_PORT=str(worker),
        MIKI_MODEL_URL=model_url,
        MIKI_API_KEY=os.environ["MIKI_API_KEY"] if opts.local_models else "local-test",
        LIVEKIT_URL=f"ws://127.0.0.1:{sfu}",
        LIVEKIT_API_KEY=key,
        LIVEKIT_API_SECRET=secret,
        MIKI_INTERNAL_TOKEN=token_urlsafe(32),
        MIKI_DEVICES=json.dumps(
            [
                {"owner": "demo", "device": d, "token": t, "timezone": "Asia/Shanghai"}
                for d, t in (("a", tok1), ("b", tok2))
            ]
        ),
    )
    sfuproc = await launch(
        stack, env, logs, "livekit", opts.server, "--config-body", json.dumps(config)
    )
    await listen(sfu, sfuproc)
    api = await launch(stack, env, logs, "api", sys.executable, "-m", "miki_duplex.api")
    workerproc = await launch(
        stack, env, logs, "worker", sys.executable, "-m", "miki_duplex.worker", "start"
    )
    await asyncio.gather(listen(control, api), listen(worker, workerproc))
    await until(
        lambda: "registered worker" in (logs / "worker.log").read_text(errors="ignore"),
        "worker registered",
        100,
    )
    http = await stack.enter_async_context(aiohttp.ClientSession())

    async def request(method, path, token=tok1, **kw):
        async with http.request(
            method,
            api_url + "/v1/calls" + path,
            headers={"Authorization": "Bearer " + token, "Idempotency-Key": "one"},
            **kw,
        ) as resp:
            assert resp.status == 200, (method, path, resp.status)
            return await resp.json()

    a, b = Desktop(), Desktop()
    stack.push_async_callback(a.leave)
    stack.push_async_callback(b.leave)
    ticket = await request("POST", "")
    path = "/" + ticket["call_id"]
    if "token" not in ticket:
        await asyncio.sleep(2)
        ticket = await request("GET", path)
    await a.enter(ticket)
    await until(lambda: a.ready(1), "output without microphone", 65)
    snap = await a.snapshot()
    assert snap["binding_epoch"] == 1 and not snap["media"]["input_subscribed"]
    if opts.fault == "reconnect":
        await a.leave()
        a = Desktop()
        stack.push_async_callback(a.leave)
        fresh = await request("GET", path)
        assert fresh["identity"] == ticket["identity"] and fresh["binding_epoch"] == 1
        await a.enter(fresh)
        await until(lambda: a.ready(1), "same desktop reconnected", 12)
        assert (await a.snapshot())["media"]["media_seq"] > snap["media"]["media_seq"]
    if opts.fault == "interrupt":
        # Sustained synthetic audio lets the listener verify pause and resume.
        original = peer.pcm
        peer.pcm = (b"\x00\x04" * 40 + b"\x00\xfc" * 40) * 6000
        await a.speak(opts.wav, 1, interrupt=peer)
        peer.pcm = original
        peer.text = "你好弥希"
    else:
        await a.speak(opts.wav, 1)
    candidate = await request(
        "POST", path + "/join", tok2, json={"expected_binding_epoch": 1, "takeover": True}
    )
    await b.enter(candidate)
    await until(lambda: b.ready(2), "handoff and new output", 16)
    assert not a.room.isconnected()
    assert all(e["binding_epoch"] == 2 for e in b.events) and not b.captions
    assert (await b.snapshot())["binding_epoch"] == 2
    await b.speak(opts.wav, 2)
    if opts.wav:
        if not opts.local_models:
            assert len(peer.asr) >= 2 and len(peer.chats) >= 2
        assert any(a["side"] == "user" and text for a, text in b.captions)
        assert all(a["binding_epoch"] == "2" for a, _ in b.captions)
        print("PASS local model gateway" if opts.local_models else "PASS audio flights", flush=True)
    if opts.fault == "retired":
        old = Desktop()
        stack.push_async_callback(old.leave)
        try:
            await old.enter(ticket)
        except rtc.ConnectError:
            pass
        await until(lambda: not b.room.isconnected(), "old ticket triggers shutdown", 12)
        assert not old.events and not old.packets and not old.captions
        print("PASS retired client isolated", flush=True)
        return
    if opts.fault == "restart":
        api.kill()
        await api.wait()
        fresh = await launch(stack, env, logs, "restart", sys.executable, "-m", "miki_duplex.api")
        await listen(control, fresh)
        await until(lambda: not b.room.isconnected(), "controller restarted, redial required", 21)
        return
    await request("DELETE", path + "?binding_epoch=2", tok2)
    await until(lambda: not b.room.isconnected(), "hangup", 8)
    print("PASS end-to-end", flush=True)


async def main():
    for name in list(os.environ):
        if name.lower() in {"all_proxy", "https_proxy", "http_proxy"}:
            del os.environ[name]
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", required=True)
    ap.add_argument("--local-models", action="store_true")
    ap.add_argument("--wav", type=Path)
    ap.add_argument("--logs", type=Path)
    ap.add_argument("--fault", choices=("retired", "restart", "reconnect", "interrupt"))
    opts = ap.parse_args()
    if opts.fault == "interrupt" and (opts.local_models or not opts.wav):
        ap.error("interrupt requires --wav and the built-in gateway")
    async with AsyncExitStack() as stack:
        logs = opts.logs or Path(stack.enter_context(tempfile.TemporaryDirectory()))
        logs.mkdir(parents=True, exist_ok=True)
        await run(opts, logs, stack)


if __name__ == "__main__":
    asyncio.run(main())
