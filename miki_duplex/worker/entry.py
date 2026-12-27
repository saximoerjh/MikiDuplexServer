"""Named worker entry point. Claim before joining; renew independently of speech."""

import asyncio
import json
import logging
import os
from contextlib import AsyncExitStack
from uuid import UUID

import aiohttp
from livekit import api
from livekit.agents import AgentServer, AutoSubscribe, JobContext, JobProcess, JobRequest
from livekit.plugins import silero

from ..adapters.models import Models
from ..config import Aliases, agent_name, required
from .control import Control, Denied
from .room import RoomJob


def prewarm(proc: JobProcess):
    proc.userdata["vad"] = silero.VAD.load(min_silence_duration=0.25)


server = AgentServer(
    setup_fnc=prewarm,
    num_idle_processes=1,
    host="127.0.0.1",
    port=int(os.getenv("MIKI_WORKER_PORT", "8892")),
    initialize_process_timeout=90,
)


def metadata(job):
    fields = json.loads(job.metadata)
    cid = UUID(hex=fields["call_id"]).hex
    if not fields["nonce"] or job.room.name != "call-" + cid or not job.dispatch_id:
        raise ValueError("invalid dispatch")
    return cid, fields["nonce"]


async def accept(req: JobRequest):
    try:
        cid, _ = metadata(req.job)
    except (ValueError, TypeError, KeyError):
        await req.reject()
        return
    await req.accept(identity="miki-" + cid, name="弥希")


async def serve(ctx, control, grant, cid):
    async with AsyncExitStack() as stack:
        models = Models(
            required("MIKI_MODEL_URL"),
            required("MIKI_API_KEY"),
            Aliases.model_validate(grant["models"]),
        )
        stack.push_async_callback(models.close)
        await models.check()
        control.require()
        await ctx.connect(auto_subscribe=AutoSubscribe.SUBSCRIBE_NONE)
        control.require()
        http = await stack.enter_async_context(aiohttp.ClientSession())
        job = RoomJob(ctx.room, control, models, ctx.proc.userdata["vad"], http, grant, cid)
        stack.push_async_callback(job.close)
        await job.run()


@server.rtc_session(agent_name=agent_name(), on_request=accept)
async def entry(ctx: JobContext):
    cid, nonce = metadata(ctx.job)
    headers = {"Authorization": "Bearer " + required("MIKI_INTERNAL_TOKEN")}
    async with aiohttp.ClientSession(
        headers=headers, timeout=aiohttp.ClientTimeout(total=3.5)
    ) as http:
        control = Control(http, required("MIKI_CONTROL_URL"), cid, ctx.job.id)
        tasks = []
        try:
            grant = await control.claim(ctx.job, nonce)
            tasks = [
                asyncio.create_task(control.maintain()),
                asyncio.create_task(serve(ctx, control, grant, cid)),
                asyncio.create_task(control.closed.wait()),
            ]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                t.result()
        except Denied as exc:
            logging.getLogger(__name__).warning("Room ended: %s", exc)
        except (TimeoutError, aiohttp.ClientError, OSError):
            logging.getLogger(__name__).warning("Room lease or connection lost")
        finally:
            control.closed.set()
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await control.release()
                # In A only, one immutable room per call. A restarted controller no longer knows it.
                if control.missing:
                    async with asyncio.timeout(3):
                        await ctx.api.room.delete_room(
                            api.DeleteRoomRequest(room=ctx.job.room.name)
                        )
            except (api.TwirpError, aiohttp.ClientError, OSError):
                logging.getLogger(__name__).warning("Could not confirm orphan room removal")
            finally:
                ctx.shutdown()
