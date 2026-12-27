import asyncio
import unittest
from unittest.mock import AsyncMock, Mock

import httpx
from fastapi import HTTPException

from miki_duplex.api.app import Claim, Operation, create_app
from miki_duplex.api.calls import LEASE, CallService, Device
from miki_duplex.config import Aliases


def device(name, owner="user"):
    return Device(owner, name, "Asia/Shanghai")


class CallsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.old = device("pc")
        self.new = device("new")
        self.now = 100.0
        self.rooms = Mock(
            dispatch=AsyncMock(return_value="dispatch"),
            find=AsyncMock(return_value="dispatch"),
            delete=AsyncMock(),
            kick=AsyncMock(),
            isolate=AsyncMock(return_value=True),
            enable=AsyncMock(),
        )
        self.rooms.ticket.side_effect = lambda c, b, enabled: {
            "identity": b.identity,
            "enabled": enabled,
        }
        self.s = CallService(self.rooms, Aliases(), lambda: self.now)
        self.addAsyncCleanup(self.s.shutdown)

    async def start(self):
        a = await self.s.create(self.old, "req")
        self.c = self.s.get(a["call_id"])
        self.claim = Claim(
            nonce=self.c.nonce,
            dispatch_id="dispatch",
            job_id="job",
            instance_id="instance",
            room=self.c.room,
        )
        self.lease = await self.s.claim(self.c, self.claim)

    async def op(self, op, epoch=1, **kw):
        req = Operation(
            job_id="job",
            instance_id="instance",
            lease_epoch=1,
            lease=self.lease["lease"],
            expected_binding_epoch=epoch,
            **kw,
        )
        return await self.s.operate(self.c, op, req)

    async def test_dispatch_loss_and_repeat(self):
        self.rooms.dispatch.side_effect = TimeoutError()
        a, b = await asyncio.gather(self.s.create(self.old, "req"), self.s.create(self.old, "req"))
        self.assertEqual(a["call_id"], b["call_id"])
        self.rooms.dispatch.assert_awaited_once()
        self.rooms.find.assert_awaited_once()
        self.assertTrue(a["enabled"])
        with self.assertRaises(HTTPException):
            await self.s.create(self.new, "req")

    async def test_lease_and_repeated_sequence(self):
        await self.start()
        self.now += 2
        self.assertEqual((await self.s.claim(self.c, self.claim))["remaining_ttl"], LEASE - 2)
        with self.assertRaises(HTTPException):
            await self.s.claim(self.c, self.claim.model_copy(update={"instance_id": "other"}))
        await self.op("renew", request_seq=2)
        self.now += 3
        self.assertEqual((await self.op("renew", request_seq=2))["remaining_ttl"], LEASE - 3)
        with self.assertRaises(HTTPException):
            await self.op("renew", request_seq=1)
        self.now += LEASE
        with self.assertRaises(HTTPException):
            await self.op("renew", request_seq=3)
        self.assertEqual(self.c.phase, "closed")
        self.assertNotIn("identity", self.s.view(self.c, self.old))
        self.assertIs(self.s.view(self.c, self.old)["redial"], True)
        with self.assertRaises(HTTPException):
            await self.s.claim(self.c, self.claim)

    async def test_handoff_fences_old_device(self):
        await self.start()
        old = self.c.binding.identity
        new = self.s.join(self.c, self.new, 1)
        self.assertFalse(new["enabled"])
        self.assertEqual(new, self.s.join(self.c, self.new, 1))
        with self.assertRaises(HTTPException):
            self.s.join(self.c, device("third"), 1)
        self.assertEqual((await self.op("verify", identity=new["identity"]))["status"], "prepare")
        first = await self.op("begin", identity=new["identity"])
        self.assertNotIn("enabled", self.s.view(self.c, self.old))
        hid = first["handoff_id"]
        await self.op("commit", handoff_id=hid)
        self.assertNotIn("enabled", self.s.view(self.c, self.new))
        with self.assertRaises(HTTPException):
            self.s.hangup(self.c, self.old, 1)
        with self.assertRaises(HTTPException):
            await self.s.create(self.old, "req")
        await self.op("activate", 2, handoff_id=hid)
        self.assertTrue(self.s.view(self.c, self.new)["enabled"])
        self.assertEqual((await self.op("verify", 2, identity=old))["status"], "close")

    async def test_hangup_wins_during_revocation(self):
        await self.start()
        new = self.s.join(self.c, self.new, 1)
        gate = asyncio.Event()

        async def waiting(*_):
            await gate.wait()
            return True

        self.rooms.isolate.side_effect = waiting
        pending = asyncio.create_task(self.op("begin", identity=new["identity"]))
        await asyncio.sleep(0)
        self.s.hangup(self.c, self.old, 1)
        self.s.hangup(self.c, self.old, 1)
        gate.set()
        with self.assertRaises(HTTPException):
            await pending
        self.assertEqual(self.c.phase, "closed")
        self.rooms.enable.assert_not_awaited()

    async def test_expire_candidate_and_expire_handoff(self):
        await self.start()
        self.s.join(self.c, self.new, 1)
        self.now += 12
        await self.op("renew", request_seq=1)
        self.now += 9
        self.assertTrue(self.s.view(self.c, self.old)["enabled"])
        self.assertIsNone(self.c.candidate)
        await self.op("renew", request_seq=2)
        new = self.s.join(self.c, self.new, 1)
        await self.op("begin", identity=new["identity"])
        self.now += 13
        self.assertTrue(self.s.view(self.c, self.old)["redial"])

    async def test_isolation_ambiguity_closes(self):
        await self.start()
        self.rooms.isolate.side_effect = TimeoutError()
        new = self.s.join(self.c, self.new, 1)
        with self.assertRaises(HTTPException):
            await self.op("begin", identity=new["identity"])
        self.assertEqual(self.c.phase, "closed")

    async def test_http_credentials(self):
        keys = [s * 32 for s in ("a", "b", "c", "d")]
        app = create_app(
            self.s,
            devices=dict(zip(keys, [self.old, self.new, device("pc", "other")])),
            internal=keys[-1],
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="https://local"
        ) as web:
            headers = lambda i: {"Authorization": "Bearer " + keys[i], "Idempotency-Key": "test"}
            self.assertEqual((await web.post("/v1/calls")).status_code, 401)
            res = await web.post("/v1/calls", headers=headers(0))
            self.assertEqual(res.status_code, 200, res.text)
            self.assertEqual(res.headers["cache-control"], "no-store")
            path = "/v1/calls/" + res.json()["call_id"]
            self.assertEqual((await web.get(path, headers=headers(2))).status_code, 404)
            self.assertNotIn("identity", (await web.get(path, headers=headers(1))).json())
            self.assertEqual((await web.get(path, headers=headers(3))).status_code, 401)
            for invalid in (False, 1, "true"):
                r = await web.post(
                    path + "/join",
                    json={"takeover": invalid, "expected_binding_epoch": 1},
                    headers=headers(1),
                )
                self.assertEqual(r.status_code, 422)
            r = await web.post(
                path.replace("/v1", "/internal") + "/claim", json={}, headers=headers(0)
            )
            self.assertEqual(r.status_code, 401)
            self.assertEqual(
                (await web.delete(path + "?binding_epoch=1", headers=headers(0))).status_code, 200
            )
            closed = (await web.get(path, headers=headers(0))).json()
            self.assertEqual(closed["phase"], "closed")
            self.assertEqual(closed["reason"], "hangup")
            self.assertIs(closed["redial"], False)

    async def test_livekit_adapter_safety(self):
        import json

        from miki_duplex.api.livekit import Rooms
        from miki_duplex.config import agent_name

        await self.start()
        rooms = Rooms("ws://127.0.0.1", "test", "s" * 32)
        self.addAsyncCleanup(rooms.close)
        self.assertTrue(rooms.ticket(self.c, self.c.binding, True)["token"])
        async with rooms.client:
            from unittest.mock import patch

            entry = Mock(
                room=self.c.room,
                agent_name=agent_name(),
                metadata=json.dumps({"call_id": self.c.id, "nonce": self.c.nonce}),
                id="did",
            )
            empty = Mock(room=self.c.room, agent_name=agent_name(), metadata="")
            with patch.object(
                rooms.client.agent_dispatch, "list_dispatch", AsyncMock(return_value=[empty, entry])
            ):
                self.assertEqual(await rooms.find(self.c), "did")
            self.c.phase = "activating"
            self.c.retired.add("old")
            rooms.members = AsyncMock(return_value={"new": None, "old": None})
            with self.assertRaises(RuntimeError):
                await rooms.enable(self.c, "new")

    async def test_shutdown_with_already_finished_background(self):
        future = asyncio.get_running_loop().create_future()
        future.set_result(None)
        self.s.background.add(future)
        await self.s.shutdown()
        self.assertFalse(self.s.background)
