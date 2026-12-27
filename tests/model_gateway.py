"""Deterministic loopback test peer for all three gateway protocols."""

import asyncio
import json

from aiohttp import web
from aiohttp.test_utils import TestServer


class Gateway:
    def __init__(self):
        self.health = {"ears": "ready", "chat": "configured", "voice": "ready"}
        self.text = "你好弥希"
        self.reply = "你好！"
        self.tool = None
        self.broken = False
        self.drop = False
        self.block = False
        self.start = asyncio.Event()
        self.cancel = asyncio.Event()
        self.asr = []
        self.chats = []
        self.synth = []
        self.pcm = b"\x10\x02" * 12000
        self.asr_ready = asyncio.Event()
        self.asr_ready.set()
        self.asr_started = asyncio.Event()

    async def open(self):
        app = web.Application()
        app.router.add_get("/health", self.status)
        app.router.add_get("/v1/models", self.listing)
        app.router.add_post("/v1/audio/transcriptions", self.recognize)
        app.router.add_post("/v1/chat/completions", self.chat)
        app.router.add_get("/v1/tts/stream", self.tts)
        self.server = TestServer(app, host="127.0.0.1")
        await self.server.start_server()
        return str(self.server.make_url("/")).rstrip("/")

    async def status(self, request):
        if request.headers.get("Authorization") != "Bearer local-test":
            raise web.HTTPUnauthorized()
        return web.json_response(self.health)

    async def listing(self, request):
        return web.json_response(
            {"data": [{"id": k, "kind": v} for k, v in zip(self.health, ("asr", "llm", "tts"))]}
        )

    async def recognize(self, request):
        form = await request.post()
        self.asr.append((form["model"], form["file"].file.read(4)))
        self.asr_started.set()
        await self.asr_ready.wait()
        return web.json_response({"text": self.text})

    async def chat(self, request):
        data = await request.json()
        self.chats.append(data)
        if self.tool and data["messages"][-1]["role"] != "tool":
            name, args = self.tool
            parts = [
                (
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "tc1",
                                "type": "function",
                                "function": {"name": name, "arguments": args[:3]},
                            }
                        ]
                    },
                    None,
                ),
                ({"tool_calls": [{"index": 0, "function": {"arguments": args[3:]}}]}, None),
                ({}, "tool_calls"),
            ]
        else:
            parts = [
                ({"content": self.reply[:1]}, None),
                ({"content": self.reply[1:]}, None),
                ({}, "stop"),
            ]
        if self.broken:
            parts = parts[:1]
        resp = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await resp.prepare(request)
        for delta, finish in parts:
            body = {
                "id": "ch1",
                "object": "chat.completion.chunk",
                "created": 123,
                "model": "chat",
                "choices": [{"delta": delta, "index": 0, "finish_reason": finish}],
            }
            await resp.write(("data: " + json.dumps(body) + "\n\n").encode())
        await resp.write(b"data: [DONE]\n\n")
        return resp

    async def tts(self, request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for msg in ws:
            data = msg.json()
            self.synth.append(data)
            if data["type"] == "start":
                self.start.set()
                if self.drop:
                    break
            if data["type"] == "cancel":
                self.cancel.set()
                break
            if data["type"] == "finish" and not self.block:
                await ws.send_bytes(self.pcm)
                await ws.send_json({"id": data["id"], "event": "done"})
        await ws.close()
        return ws
