"""LiveKit streaming TTS for the MikiPipelineModelServer clause protocol."""

import asyncio
from contextlib import suppress
from uuid import uuid4

import aiohttp
from livekit.agents import APIConnectOptions, APIError, tts, utils

ONCE = APIConnectOptions(max_retry=0, timeout=10)


class MikiTTS(tts.TTS):
    def __init__(self, http: aiohttp.ClientSession, model: str, url: str):
        super().__init__(
            capabilities=tts.TTSCapabilities(streaming=True), sample_rate=24000, num_channels=1
        )
        self.http = http
        self.url = url
        self._model = model

    @property
    def model(self):
        return self._model

    @property
    def provider(self):
        return "miki"

    def synthesize(self, text, *, conn_options=ONCE):
        return self._synthesize_with_stream(
            text, conn_options=APIConnectOptions(max_retry=0, timeout=conn_options.timeout)
        )

    def stream(self, *, conn_options=ONCE):
        return _Stream(
            tts=self, conn_options=APIConnectOptions(max_retry=0, timeout=conn_options.timeout)
        )


class _Stream(tts.SynthesizeStream):
    async def _run(self, output_emitter):
        output_emitter.initialize(
            request_id=uuid4().hex,
            sample_rate=24000,
            num_channels=1,
            mime_type="audio/pcm",
            frame_size_ms=20,
            stream=True,
        )
        async for first in self._input_ch:
            if isinstance(first, str) and first.strip():
                ident = uuid4().hex
                output_emitter.start_segment(segment_id=ident)
                break
        else:
            return
        self._mark_started()
        timeout = self._conn_options.timeout

        async def send_text(ws):
            async for item in self._input_ch:
                if isinstance(item, self._FlushSentinel):
                    break
                await ws.send_json({"id": ident, "type": "append", "text": item})
            await ws.send_json({"id": ident, "type": "finish"})

        async def read_audio(ws):
            received = False
            while True:
                msg = await ws.receive(timeout=timeout)
                if msg.type == aiohttp.WSMsgType.BINARY:
                    if not msg.data or len(msg.data) % 2:
                        raise APIError("Invalid PCM16", retryable=False)
                    received = True
                    output_emitter.push(msg.data)
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    data = msg.json()
                    if (
                        not received
                        or not isinstance(data, dict)
                        or data.get("id") != ident
                        or data.get("event") != "done"
                    ):
                        raise APIError("Miki TTS incomplete", retryable=False)
                    return
                else:
                    raise ConnectionError("Miki TTS disconnected")

        try:
            # A fresh socket per utterance prevents untagged PCM crossing a cancellation.
            async with (
                asyncio.timeout(60),
                self._tts.http.ws_connect(
                    self._tts.url, timeout=aiohttp.ClientWSTimeout(ws_close=0.2)
                ) as ws,
            ):
                await ws.send_json(
                    {
                        "id": ident,
                        "type": "start",
                        "text": first,
                        "model": self._tts.model,
                        "mode": "clause",
                    }
                )
                tasks = [asyncio.create_task(send_text(ws)), asyncio.create_task(read_audio(ws))]
                try:
                    await asyncio.gather(*tasks)
                except BaseException:
                    await utils.aio.cancel_and_wait(*tasks)
                    with suppress(aiohttp.ClientError, OSError):
                        async with asyncio.timeout(0.15):
                            await ws.send_json({"id": ident, "type": "cancel"})
                    raise
        except (aiohttp.ClientError, OSError, ValueError):
            raise APIError("Miki TTS unavailable", retryable=False) from None
