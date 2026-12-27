"""Opt-in real Open-Meteo acceptance. Prints only the normalized public forecast."""

import argparse
import asyncio
from dataclasses import replace
from datetime import UTC, datetime

import aiohttp

from miki_duplex.runtime.tasks import TaskRegistry
from miki_duplex.runtime.turns import TurnController
from miki_duplex.tools.gateway import Origin, Principal, ToolGateway
from miki_duplex.tools.weather import CREDIT, ToolError
from tests.test_turns import Handle


async def run(city, region):
    async with aiohttp.ClientSession(trust_env=True) as http:
        gateway = ToolGateway(
            http,
            Principal("probe", "local", 1),
            lambda: True,
            lambda o: o.binding_epoch == 1,
            "Asia/Shanghai",
        )
        tasks = TaskRegistry(gateway)
        heard = []

        def say(text):
            heard.append(text)
            return Handle()

        turns = TurnController(tasks, 1, say, lambda: True)
        origin = Origin(1, turns.start(1), "initial", datetime.now(UTC))
        cmd = gateway.authorize_submit(origin, {"city": city, "region": region})
        try:
            first = tasks.submit(cmd)
            turns.offer(await tasks.take())
            turns.settle((1,), 1)
            row = tasks.lookup(first.ref)
            if not row or not row.result:
                raise ToolError(heard[0] if heard else "来源授权已失效。")
            print(CREDIT)
            print(row.result.days)
            print(heard[0])
            next(iter(turns.foreground.values())).handle.finish()
            count = len(gateway.requests)
            turns.replay(turns.origin(turns.start(1), "replay"), "q1", 1)
            turns.settle((2,), 1)
            assert heard == [heard[0]] * 2 and len(gateway.requests) == count
            print("PASS verified replay with no additional HTTP request")
            fresh = tasks.submit(
                replace(cmd, origin=turns.origin(turns.start(1), "refresh")),
                query_ref="q1",
                base_version=1,
                refresh=True,
                keep_dates=True,
            )
            row = tasks.lookup(await tasks.take())
            if not row or not row.result:
                raise ToolError(row.error if row else "来源授权已失效。")
            assert (
                fresh.ref.version == 2
                and fresh.ref.task_id != first.ref.task_id
                and len(gateway.requests) > count
            )
            print("PASS refreshed", row.result.speech())
        finally:
            await tasks.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("city", help="城市名，例如杭州")
    parser.add_argument("region", nargs="?", default="", help="同名城市所在地区，例如浙江")
    args = parser.parse_args()
    try:
        asyncio.run(run(args.city, args.region))
    except ToolError as exc:
        raise SystemExit(str(exc)) from None
