"""Desktop API and private worker routes. Deploy behind HTTPS in a single process."""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from secrets import compare_digest
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, ConfigDict, Field

from ..config import Aliases, required
from .calls import CallService, Device
from .livekit import Rooms


class Input(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class Takeover(Input):
    takeover: bool
    expected_binding_epoch: int = Field(ge=1)


Id = Annotated[str, Field(min_length=1, max_length=256)]


class Claim(Input):
    room: Id
    dispatch_id: Id
    job_id: Id
    instance_id: Id
    nonce: Id


class Operation(Input):
    job_id: Id
    instance_id: Id
    lease_epoch: int
    lease: Id
    request_seq: int = 0
    expected_binding_epoch: int = 0
    identity: str = ""
    handoff_id: str = ""


def create_app(service=None, *, devices=None, internal=None):
    if devices is None:
        devices = {}
        try:
            for row in json.loads(required("MIKI_DEVICES")):
                token = row["token"]
                if token in devices or not row["owner"] or not row["device"]:
                    raise ValueError
                devices[token] = Device(row["owner"], row["device"], ZoneInfo(row["timezone"]).key)
        except (KeyError, ValueError, TypeError):
            raise ValueError("invalid MIKI_DEVICES") from None
    internal = internal or required("MIKI_INTERNAL_TOKEN")
    if (
        not devices
        or internal in devices
        or any(len(k) < 24 or not k.isascii() or " " in k for k in [internal, *devices])
    ):
        raise ValueError("separate worker and desktop credentials of 24+ characters required")
    aliases = Aliases.model_validate_json(os.getenv("MIKI_ALIASES", "{}"))

    @asynccontextmanager
    async def lifespan(app):
        nonlocal service
        if not service:
            rooms = Rooms(
                required("LIVEKIT_URL"),
                required("LIVEKIT_API_KEY"),
                required("LIVEKIT_API_SECRET"),
                os.getenv("LIVEKIT_PUBLIC_URL"),
            )
            service = CallService(rooms, aliases)
        reaper = asyncio.create_task(service.reap())
        try:
            yield
        finally:
            reaper.cancel()
            await asyncio.gather(reaper, return_exceptions=True)
            await service.shutdown()
            await service.rooms.close()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    bearer = HTTPBearer(auto_error=False)

    @app.exception_handler(RequestValidationError)
    async def invalid(request, exc):
        return JSONResponse({"detail": "invalid request"}, status_code=422)

    @app.middleware("http")
    async def private(request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    def desktop(auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
        if auth and auth.credentials.isascii():
            for token, user in devices.items():
                if compare_digest(auth.credentials, token):
                    return user
        raise HTTPException(401, "desktop authentication required")

    def worker(auth: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]):
        if (
            not auth
            or not auth.credentials.isascii()
            or not compare_digest(auth.credentials, internal)
        ):
            raise HTTPException(401, "worker authentication required")

    @app.post("/v1/calls")
    async def create(
        idempotency_key: Annotated[str, Header(min_length=1, max_length=128)],
        user: Annotated[Device, Depends(desktop)],
    ):
        return await service.create(user, idempotency_key)

    @app.get("/v1/calls")
    async def list_calls(user: Annotated[Device, Depends(desktop)]):
        result = []
        for c in list(service.store.calls.values()):
            if c.owner == user.owner:
                service.check(c)
                if c.phase != "closed":
                    result.append(
                        {"call_id": c.id, "phase": c.phase, "binding_epoch": c.binding.epoch}
                    )
        return result

    @app.get("/v1/calls/{cid}")
    async def get(cid: str, user: Annotated[Device, Depends(desktop)]):
        return service.view(service.get(cid, user), user)

    @app.post("/v1/calls/{cid}/join")
    async def join(cid: str, req: Takeover, user: Annotated[Device, Depends(desktop)]):
        if not req.takeover:
            raise HTTPException(422, "explicit takeover required")
        return service.join(service.get(cid, user), user, req.expected_binding_epoch)

    @app.delete("/v1/calls/{cid}")
    async def hangup(cid: str, binding_epoch: int, user: Annotated[Device, Depends(desktop)]):
        service.hangup(service.get(cid, user), user, binding_epoch)
        return {"phase": "closed"}

    @app.post("/internal/calls/{cid}/claim", dependencies=[Depends(worker)])
    async def claim(cid: str, req: Claim):
        return await service.claim(service.get(cid), req)

    @app.post("/internal/calls/{cid}/{op}", dependencies=[Depends(worker)])
    async def operate(
        cid: str,
        op: Literal["renew", "verify", "begin", "commit", "activate", "release"],
        req: Operation,
    ):
        return await service.operate(service.get(cid), op, req)

    return app
