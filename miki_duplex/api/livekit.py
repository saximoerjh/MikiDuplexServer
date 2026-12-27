"""Privileged LiveKit operations. No participant may select its room or identity."""

import json
from datetime import timedelta

import aiohttp
from livekit import api

from ..config import agent_name


class Rooms:
    def __init__(self, url, key, secret, public_url=None):
        self.public_url = public_url or url
        self.key = key
        self.secret = secret
        self.client = api.LiveKitAPI(
            url, key, secret, failover=False, timeout=aiohttp.ClientTimeout(total=3)
        )

    async def close(self):
        await self.client.aclose()

    def ticket(self, c, binding, enabled):
        grants = api.VideoGrants(
            room_join=True,
            room=c.room,
            can_subscribe=enabled,
            can_publish=enabled,
            can_publish_sources=["microphone"] if enabled else None,
            can_publish_data=enabled,
            can_update_own_metadata=False,
            can_manage_agent_session=False,
        )
        token = (
            api.AccessToken(self.key, self.secret)
            .with_identity(binding.identity)
            .with_ttl(timedelta(seconds=45))
            .with_grants(grants)
            .to_jwt()
        )
        return {
            "url": self.public_url,
            "room": c.room,
            "identity": binding.identity,
            "agent_identity": c.agent,
            "token": token,
            "expires_in": 45,
        }

    async def dispatch(self, c):
        req = api.CreateAgentDispatchRequest(
            agent_name=agent_name(),
            room=c.room,
            metadata=json.dumps({"call_id": c.id, "nonce": c.nonce}),
        )
        d = await self.client.agent_dispatch.create_dispatch(req)
        return d.id

    async def find(self, c):
        for d in await self.client.agent_dispatch.list_dispatch(c.room):
            try:
                metadata = json.loads(d.metadata)
            except ValueError:
                continue
            if (
                d.room == c.room
                and d.agent_name == agent_name()
                and metadata == {"call_id": c.id, "nonce": c.nonce}
            ):
                return d.id
        return None

    async def members(self, c):
        rows = await self.client.room.list_participants(api.ListParticipantsRequest(room=c.room))
        return {p.identity: p for p in rows.participants}

    async def isolate(self, c, old, candidate):
        people = await self.members(c)
        if candidate not in people:
            return False
        if old in people:
            await self.client.room.update_participant(
                api.UpdateParticipantRequest(
                    room=c.room,
                    identity=old,
                    permission=api.ParticipantPermission(
                        can_publish=False, can_subscribe=False, can_publish_data=False
                    ),
                )
            )
            await self.kick(c, old)
        people = await self.members(c)
        if old in people or candidate not in people:
            raise RuntimeError("participant isolation uncertain")
        return True

    async def enable(self, c, identity):
        people = await self.members(c)
        if c.phase != "activating" or c.retired.intersection(people) or identity not in people:
            raise RuntimeError("unsafe activation")
        p = await self.client.room.update_participant(
            api.UpdateParticipantRequest(
                room=c.room,
                identity=identity,
                permission=api.ParticipantPermission(
                    can_publish=True,
                    can_subscribe=True,
                    can_publish_data=True,
                    can_publish_sources=[api.TrackSource.MICROPHONE],
                ),
            )
        )
        people = await self.members(c)
        if (
            identity not in people
            or c.retired.intersection(people)
            or p.identity != identity
            or not p.permission.can_subscribe
            or not p.permission.can_publish_data
            or not p.permission.can_publish
        ):
            raise RuntimeError("new participant not active")

    async def kick(self, c, identity):
        await self.client.room.remove_participant(
            api.RoomParticipantIdentity(room=c.room, identity=identity)
        )

    async def delete(self, c):
        await self.client.room.delete_room(api.DeleteRoomRequest(room=c.room))
