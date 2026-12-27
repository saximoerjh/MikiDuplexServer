"""Single-loop call authority. State transitions never await network I/O inside a decision."""

import asyncio
import logging
from dataclasses import dataclass, field
from secrets import compare_digest, token_urlsafe
from time import monotonic
from uuid import uuid4

from fastapi import HTTPException

from ..config import Aliases

LEASE = 15
HANDOFF = 12


@dataclass(frozen=True)
class Device:
    owner: str
    device: str
    timezone: str


@dataclass(frozen=True)
class Binding:
    device: str
    epoch: int
    identity: str = field(default_factory=lambda: "pc-" + uuid4().hex)

    def public(self):
        return {"identity": self.identity, "binding_epoch": self.epoch}


@dataclass
class Lease:
    job_id: str
    instance_id: str
    expires: float
    token: str = field(default_factory=lambda: token_urlsafe(32), repr=False)
    sequence: int = 0


@dataclass
class Call:
    id: str
    owner: str
    timezone: str
    binding: Binding
    aliases: Aliases
    deadline: float
    nonce: str = field(default_factory=lambda: token_urlsafe(24), repr=False)
    phase: str = "dispatching"
    dispatch_id: str = ""
    lease: Lease | None = None
    candidate: Binding | None = None
    handoff_id: str = ""
    handoff_until: float = 0
    retired: set[str] = field(default_factory=set)
    reason: str = ""

    @property
    def room(self):
        return "call-" + self.id

    @property
    def agent(self):
        return "miki-" + self.id


class CallStore:
    def __init__(self):
        self.calls: dict[str, Call] = {}
        self.creates: dict[tuple[str, str], tuple[str, str]] = {}

    def forget(self, c):
        self.calls.pop(c.id, None)
        self.creates = {k: v for k, v in self.creates.items() if v[1] != c.id}


class CallService:
    def __init__(self, rooms, aliases: Aliases, clock=monotonic):
        self.rooms = rooms
        self.aliases = aliases
        self.clock = clock
        self.store = CallStore()
        self.background = set()

    def _spawn(self, coro):
        t = asyncio.create_task(coro)
        self.background.add(t)
        t.add_done_callback(self.background.discard)
        return t

    async def _cleanup(self, c, identity=None):
        for wait in (0, 0.4, 1):
            try:
                await asyncio.sleep(wait)
                if identity:
                    await self.rooms.kick(c, identity)
                else:
                    await self.rooms.delete(c)
                return
            except Exception:  # noqa: BLE001, S112 - cleanup is idempotent and bounded
                continue
        logging.getLogger(__name__).warning("Unable to confirm room cleanup for %s", c.id)

    def close(self, c, reason):
        if c.phase == "closed":
            return
        c.phase = "closed"
        c.reason = reason
        c.deadline = self.clock() + 300
        c.candidate = None
        self._spawn(self._cleanup(c))

    def check(self, c):
        now = self.clock()
        if c.phase == "closed":
            if now >= c.deadline:
                self.store.forget(c)
        elif now >= (c.lease.expires if c.lease else c.deadline):
            self.close(c, "redial")
        elif c.handoff_until and now >= c.handoff_until:
            if c.phase == "active" and c.candidate:
                self._spawn(self._cleanup(c, c.candidate.identity))
                c.candidate = None
                c.handoff_until = 0
            else:
                self.close(c, "handoff_expired")

    async def reap(self):
        while True:
            for c in list(self.store.calls.values()):
                self.check(c)
            await asyncio.sleep(0.5)

    async def shutdown(self):
        for c in self.store.calls.values():
            self.close(c, "shutdown")
        while self.background:
            tasks = list(self.background)
            await asyncio.gather(*tasks, return_exceptions=True)
            self.background.difference_update(tasks)

    def get(self, cid, user=None):
        c = self.store.calls.get(cid)
        if not c or user and user.owner != c.owner:
            raise HTTPException(404, "call not found")
        self.check(c)
        return c

    async def create(self, user, key):
        k = (user.owner, key)
        if entry := self.store.creates.get(k):
            if entry[0] != user.device:
                raise HTTPException(409, "idempotency key already in use")
            c = self.get(entry[1], user)
            if c.binding.device != user.device or c.binding.epoch != 1:
                raise HTTPException(409, "call transferred")
            return self.view(c, user)
        if (
            len(self.store.calls) >= 4096
            or sum(c.owner == user.owner and c.phase != "closed" for c in self.store.calls.values())
            >= 4
        ):
            raise HTTPException(429, "call capacity exceeded")
        c = Call(
            uuid4().hex,
            user.owner,
            user.timezone,
            Binding(user.device, 1),
            self.aliases,
            self.clock() + 45,
        )
        self.store.calls[c.id] = c
        self.store.creates[k] = (user.device, c.id)
        task = self._spawn(self._dispatch(c))
        await asyncio.wait({task}, timeout=1.5)
        return self.view(c, user)

    def _confirm(self, c, dispatch_id):
        self.check(c)
        if c.phase == "closed":
            self._spawn(self._cleanup(c))
        elif c.dispatch_id and c.dispatch_id != dispatch_id:
            self.close(c, "dispatch_conflict")
        elif dispatch_id and not c.dispatch_id:
            c.dispatch_id = dispatch_id
            c.phase = "connecting"

    async def _dispatch(self, c):
        try:
            self._confirm(c, await self.rooms.dispatch(c))
        except Exception:  # noqa: BLE001, S110 - a lost dispatch response is ambiguous
            pass
        for delay in (0, 0.25, 0.75):
            if c.dispatch_id:
                return
            await asyncio.sleep(delay)
            try:
                self._confirm(c, await self.rooms.find(c))
            except Exception:  # noqa: BLE001, S112 - never dispatch twice
                continue
        if not c.dispatch_id:
            self.close(c, "dispatch_unknown")

    def view(self, c, user):
        self.check(c)
        reply = {"call_id": c.id, "phase": c.phase, "binding_epoch": c.binding.epoch}
        if c.phase == "closed":
            return {**reply, "reason": c.reason, "redial": c.reason != "hangup"}
        if c.binding.device == user.device and c.phase in ("connecting", "active"):
            reply.update(self.rooms.ticket(c, c.binding, True))
            if c.lease:
                reply["lease_epoch"] = 1
        elif c.phase == "active" and c.candidate and c.candidate.device == user.device:
            reply.update(self.rooms.ticket(c, c.candidate, False))
            reply.update(phase="candidate", binding_epoch=c.candidate.epoch)
        return reply

    def join(self, c, user, expected):
        self.check(c)
        if c.phase != "active" or c.binding.epoch != expected or user.device == c.binding.device:
            raise HTTPException(409, "call or binding changed")
        if c.candidate and c.candidate.device != user.device:
            raise HTTPException(409, "another handoff pending")
        if not c.candidate:
            c.candidate = Binding(user.device, expected + 1)
            c.handoff_until = self.clock() + 20
        return self.view(c, user)

    def hangup(self, c, user, expected):
        if c.binding.device != user.device or expected != c.binding.epoch:
            raise HTTPException(409, "not current device")
        self.close(c, "hangup")

    def _state(self, c):
        return {
            "phase": c.phase,
            "remaining_ttl": max(0, c.lease.expires - self.clock()),
            "binding": c.binding.public(),
            "lease_epoch": 1,
        }

    async def claim(self, c, req):
        if not compare_digest(req.nonce.encode(), c.nonce.encode()) or req.room != c.room:
            raise HTTPException(403, "invalid dispatch")
        if not c.dispatch_id and c.phase == "dispatching":
            try:
                self._confirm(c, await self.rooms.find(c))
            except Exception:  # noqa: BLE001 - treat ambiguous remote state as failure
                raise HTTPException(503, "verification pending") from None
        self.check(c)
        if c.phase == "dispatching":
            raise HTTPException(503, "verification pending")
        if c.phase == "closed" or req.dispatch_id != c.dispatch_id:
            raise HTTPException(409, "inactive dispatch")
        if c.lease:
            if (c.lease.job_id, c.lease.instance_id) != (req.job_id, req.instance_id):
                raise HTTPException(409, "already claimed")
        else:
            c.lease = Lease(req.job_id, req.instance_id, self.clock() + LEASE)
            c.phase = "active"
        return {
            **self._state(c),
            "lease": c.lease.token,
            "owner_id": c.owner,
            "timezone": c.timezone,
            "models": c.aliases.model_dump(),
        }

    def authorize(self, c, req):
        self.check(c)
        l = c.lease
        if (
            not l
            or c.phase == "closed"
            or req.lease_epoch != 1
            or (l.job_id, l.instance_id) != (req.job_id, req.instance_id)
            or not compare_digest(l.token.encode(), req.lease.encode())
        ):
            raise HTTPException(409, "lease invalid")

    async def operate(self, c, op, req):
        self.authorize(c, req)
        if op == "release":
            self.close(c, "redial")
            return {"phase": "closed"}
        if op == "renew":
            if req.request_seq < 1 or req.request_seq < c.lease.sequence:
                raise HTTPException(409, "stale sequence")
            if req.request_seq > c.lease.sequence:
                c.lease.sequence = req.request_seq
                c.lease.expires = self.clock() + LEASE
            return self._state(c)
        if req.handoff_id and c.handoff_id == req.handoff_id:
            if (
                op == "commit"
                and c.phase in ("committed", "active")
                and req.expected_binding_epoch + 1 == c.binding.epoch
            ):
                return self._state(c)
            if (
                op == "activate"
                and c.phase == "active"
                and req.expected_binding_epoch == c.binding.epoch
            ):
                return self._state(c)
        if req.expected_binding_epoch != c.binding.epoch:
            raise HTTPException(409, "stale binding")
        if op == "verify":
            if req.identity in c.retired:
                self.close(c, "retired_device")
                return {"status": "close"}
            if c.phase == "active" and c.candidate and req.identity == c.candidate.identity:
                return {"status": "prepare", "candidate": c.candidate.public()}
            return {"status": "reject"}
        if op == "begin":
            if c.phase != "active" or not c.candidate or c.candidate.identity != req.identity:
                return {"status": "abort"}
            c.handoff_id = uuid4().hex
            c.handoff_until = self.clock() + HANDOFF
            c.phase = "isolating"
            try:
                ok = await self.rooms.isolate(c, c.binding.identity, req.identity)
            except Exception:  # noqa: BLE001 - treat ambiguous remote state as failure
                self.close(c, "isolation_unknown")
                raise HTTPException(409, "isolation uncertain") from None
            self.authorize(c, req)
            if not ok:
                c.phase = "active"
                c.handoff_id = ""
                c.candidate = None
                c.handoff_until = 0
                return {"status": "abort"}
            c.retired.add(c.binding.identity)
            c.phase = "isolated"
            return {"status": "isolated", "handoff_id": c.handoff_id, **self._state(c)}
        if not req.handoff_id or req.handoff_id != c.handoff_id:
            raise HTTPException(409, "invalid handoff")
        if op == "commit" and c.phase == "isolated":
            c.binding = c.candidate
            c.candidate = None
            c.phase = "committed"
            return self._state(c)
        if op == "activate" and c.phase == "committed":
            c.phase = "activating"
            try:
                await self.rooms.enable(c, c.binding.identity)
            except Exception:  # noqa: BLE001 - treat ambiguous remote state as failure
                self.close(c, "activation_unknown")
                raise HTTPException(409, "activation uncertain") from None
            self.authorize(c, req)
            c.phase = "active"
            c.handoff_until = 0
            return self._state(c)
        raise HTTPException(409, "handoff conflict")
