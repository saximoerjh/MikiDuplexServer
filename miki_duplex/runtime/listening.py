"""Separate each microphone before VAD, and retain the original source through HTTP."""

import asyncio
import re
from uuid import uuid4

from livekit.agents import vad

from ..adapters.models import Segment


def acknowledgement(text: str, duration: float, overlap: bool, statement: bool):
    return bool(
        overlap
        and statement
        and 0 < duration <= 0.35
        and re.fullmatch(r"嗯嗯?[。.]?", text.strip())
    )


async def segments(audio, detector, agent):
    queue = asyncio.Queue(maxsize=4)

    async def listen(stream, key):
        epoch, sid = key
        current = None
        try:
            async for e in stream:
                if key != agent.source():
                    return
                if e.type == vad.VADEventType.START_OF_SPEECH:
                    seq = agent.turns.start(epoch)
                    if seq is not None:
                        agent.events.user_start(seq, epoch)
                        current = Segment(epoch, sid, seq, uuid4().hex)
                        overlap = bool(agent.events.speech_id)
                        statement = agent.statement()
                elif e.type == vad.VADEventType.END_OF_SPEECH and current:
                    await queue.put((current, e.frames, e.speech_duration, overlap, statement))
                    current = None
        finally:
            if current:
                agent.turns.settle((current.input_seq,), epoch)

    async def feed():
        key = stream = reader = None

        async def close():
            if stream:
                if asyncio.current_task().cancelling():
                    reader.cancel()
                else:
                    stream.end_input()
                try:
                    await reader
                finally:
                    await stream.aclose()

        try:
            async for frame in audio:
                stamp = frame.userdata.get("miki_source")
                if not stamp or stamp != agent.source():
                    continue
                if stamp != key:
                    await close()
                    key = stamp
                    stream = detector.stream()
                    reader = asyncio.create_task(listen(stream, key))
                if reader.done():
                    await reader
                    return
                stream.push_frame(frame)
        finally:
            await close()

    forward = asyncio.create_task(feed())
    try:
        while True:
            take = asyncio.create_task(queue.get())
            await asyncio.wait([take, forward], return_when=asyncio.FIRST_COMPLETED)
            if take.done():
                yield take.result()
            else:
                await forward
                break
    finally:
        take.cancel()
        forward.cancel()
        await asyncio.gather(take, forward, return_exceptions=True)
