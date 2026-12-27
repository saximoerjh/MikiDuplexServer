"""Aliases come exclusively from the call service, provider credentials stay in the model gateway."""

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

import aiohttp
from livekit.agents import APIError, llm
from livekit.plugins import openai

from ..config import Aliases
from .tts import ONCE, MikiTTS


@dataclass(frozen=True)
class Segment:
    binding_epoch: int
    track_sid: str
    input_seq: int
    request_id: str


class Models:
    def __init__(self, base: str, key: str, aliases: Aliases):
        parsed = urlsplit(base)
        if (
            not key
            or not parsed.hostname
            or parsed.username
            or parsed.query
            or parsed.fragment
            or parsed.scheme not in ("http", "https")
        ):
            raise ValueError("invalid gateway settings")
        self.base = base.rstrip("/")
        self.aliases = aliases

        async def reject_redirect(*_):
            raise aiohttp.ClientError("unexpected redirect")

        trace = aiohttp.TraceConfig()
        trace.on_request_redirect.append(reject_redirect)
        self.http = aiohttp.ClientSession(
            trace_configs=[trace],
            headers={"Authorization": f"Bearer {key}"},
            timeout=aiohttp.ClientTimeout(total=10),
        )
        self.http._retry_connection = False
        args = {"base_url": self.base + "/v1", "api_key": key}
        self.stt = openai.STT(**args, model=aliases.asr, language="zh", use_realtime=False)
        self.llm = openai.LLM(
            **args,
            model=aliases.llm,
            max_retries=0,
            parallel_tool_calls=False,
            _strict_tool_schema=False,
        )
        self.tts = MikiTTS(self.http, aliases.tts, self.base + "/v1/tts/stream")

    async def check(self):
        async def read(path):
            async with self.http.get(self.base + path, allow_redirects=False) as resp:
                if resp.status != 200:
                    raise RuntimeError("model gateway unavailable")
                return await resp.json()

        health, listing = await asyncio.gather(read("/health"), read("/v1/models"))
        available = {m["id"]: m["kind"] for m in listing["data"]}
        for kind, name in self.aliases.model_dump().items():
            if health.get(name) not in ("ready", "configured") or available.get(name) != kind:
                raise RuntimeError(f"required model unavailable: {name}")

    async def recognize(self, frames, source: Segment, valid: Callable[[Segment], bool]):
        if not valid(source):
            return None
        async with asyncio.timeout(10):
            event = await self.stt.recognize(frames, conn_options=ONCE)
        if valid(source):
            event.request_id = source.request_id
            return event

    async def chat(self, chat_ctx: llm.ChatContext, tools, **options):
        options.pop("conn_options", None)
        pending = []
        async with (
            asyncio.timeout(30),
            self.llm.chat(chat_ctx=chat_ctx, tools=tools, conn_options=ONCE, **options) as stream,
        ):
            async for chunk in stream:
                if chunk.delta and chunk.delta.tool_calls:
                    for call in chunk.delta.tool_calls:
                        try:
                            if not call.call_id or not isinstance(json.loads(call.arguments), dict):
                                raise ValueError
                        except (ValueError, TypeError):
                            raise APIError("Incomplete tool call", retryable=False) from None
                    pending.append(chunk)
                else:
                    yield chunk
        # Do not dispatch anything if the stream failed mid-arguments.
        for chunk in pending:
            yield chunk

    async def close(self):
        await asyncio.gather(
            self.stt.aclose(), self.llm.aclose(), self.tts.aclose(), self.http.close()
        )
