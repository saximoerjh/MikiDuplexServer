"""A job keeps only its own local monotonic lease deadline."""

import asyncio
from time import monotonic
from uuid import uuid4

import aiohttp

from ..room.events import Destination


class Denied(Exception):
    pass


class Control:
    def __init__(self, http, base, call_id, job_id):
        self.http = http
        self.path = base.rstrip("/") + "/internal/calls/" + call_id + "/"
        self.proof = {"job_id": job_id, "instance_id": uuid4().hex}
        self.until = 0.0
        self.binding: Destination | None = None
        self.closed = asyncio.Event()
        self.missing = False

    def active(self):
        return not self.closed.is_set() and monotonic() < self.until

    def require(self):
        if not self.active():
            self.closed.set()
            raise Denied("invalid or expired job lease")

    async def _post(self, op, body):
        async with self.http.post(
            self.path + op, json={**self.proof, **body}, allow_redirects=False
        ) as response:
            if response.status >= 500:
                raise ConnectionError("control unavailable")
            if response.status != 200:
                if response.status == 404 and "lease" in self.proof:
                    self.missing = True
                self.closed.set()
                raise Denied("control rejected job")
            return await response.json()

    def _extend(self, sent, data):
        self.until = sent + data["remaining_ttl"] - 0.75
        self.require()

    async def claim(self, job, nonce):
        for attempt in range(3):
            sent = monotonic()
            try:
                data = await self._post(
                    "claim", {"nonce": nonce, "room": job.room.name, "dispatch_id": job.dispatch_id}
                )
                self.proof.update(lease=data["lease"], lease_epoch=data["lease_epoch"])
                self._extend(sent, data)
                self.binding = Destination(**data["binding"])
                return data
            except (aiohttp.ClientError, OSError):
                if attempt == 2:
                    raise
                await asyncio.sleep(0.3)

    async def request(self, op, **fields):
        self.require()
        reply = await self._post(
            op, dict(expected_binding_epoch=self.binding.binding_epoch, **fields)
        )
        self.require()
        return reply

    async def maintain(self):
        seq = 1
        delay = 4.0
        try:
            while self.active():
                async with asyncio.timeout(max(0, self.until - monotonic())):
                    await asyncio.sleep(delay)
                    sent = monotonic()
                    try:
                        data = await self.request("renew", request_seq=seq)
                    except (aiohttp.ClientError, OSError):
                        delay = 0.5
                        continue
                    self._extend(sent, data)
                    seq += 1
                    delay = 4.0
        except (TimeoutError, Denied):
            pass
        finally:
            self.closed.set()

    async def release(self):
        self.closed.set()
        if "lease" in self.proof:
            try:
                await self._post("release", {})
            except (aiohttp.ClientError, OSError, Denied):
                return
            self.proof.pop("lease", None)
