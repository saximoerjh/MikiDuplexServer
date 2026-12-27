import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

from miki_duplex.tools.gateway import Origin, Principal, ToolGateway
from miki_duplex.tools.weather import VARIABLES, ToolError, WeatherArgs, resolve, select_place

PLACE = {
    "id": 1,
    "name": "杭州",
    "admin1": "浙江",
    "latitude": 30.3,
    "longitude": 120.2,
    "timezone": "Asia/Shanghai",
}


def origin(key="r1"):
    return Origin(1, 1, key, datetime.now(UTC))


def gateway():
    return ToolGateway(
        MagicMock(),
        Principal("owner", "call", 1),
        lambda: True,
        lambda o: o.binding_epoch == 1,
        "Asia/Shanghai",
    )


def forecast(params):
    return {
        "daily_units": VARIABLES,
        "daily": {
            "time": [params["start_date"]],
            **{k: [v] for k, v in zip(VARIABLES, [1, 10, 20, 0])},
        },
    }


class ToolsTest(unittest.IsolatedAsyncioTestCase):
    def test_submit(self):
        g = gateway()
        self.assertIn("星期", g.get_datetime(origin()))
        for arg in [
            {"owner_id": "xx"},
            {"url": "x"},
            {"dates": ["2026-02-29"]},
            {"city": "http://bad"},
        ]:
            with self.assertRaises(ToolError):
                g.authorize_submit(origin(), {"city": "杭州", **arg})
        with self.assertRaises(ToolError):
            g.get_datetime(Origin(2, 2, "x", datetime.now(UTC)))
        with self.assertRaises(ToolError):
            g.get_datetime(origin(), "../etc/passwd")
        self.assertEqual(resolve("下周三", datetime(2026, 12, 27).date()).isoformat(), "2026-12-30")

    def test_ambiguity(self):
        raw = {"results": [PLACE, dict(PLACE, admin1="四川")]}
        with self.assertRaisesRegex(ToolError, "浙江还是四川"):
            select_place(raw, WeatherArgs(city="杭州"))
        self.assertEqual(select_place(raw, WeatherArgs(city="杭州", region="浙江省")).id, 1)

    async def test_forecast(self):
        g = gateway()

        async def fetch(url, p):
            self.assertNotIn("owner", str(p))
            return {"results": [PLACE]} if "name" in p else forecast(p)

        g._get = fetch
        cmd = g.authorize_submit(origin(), {"city": "杭州"})
        result = await g.execute(cmd, lambda: True)
        self.assertIn("10到20", result.speech())
        self.assertIn("百分之0", result.speech())
        self.assertGreater(result.expires_at, result.fetched_at)
        g.accepts = lambda _: False
        self.assertTrue(g.allowed(cmd))
        g.revoke()
        self.assertFalse(g.allowed(cmd))

    async def test_validation_and_stale_resolution(self):
        g = gateway()
        cmd = g.authorize_submit(origin(), {"city": "杭州"})
        g._get = AsyncMock(side_effect=[{"results": [PLACE]}, {"daily": {}}])
        with self.assertRaises(ToolError):
            await g.execute(cmd, lambda: True)
        g._get = AsyncMock(return_value={"results": [PLACE]})
        with self.assertRaises(ToolError):
            await g.execute(cmd, iter([True, False]).__next__)
        self.assertEqual(g._get.await_count, 1)
        cmd = g.authorize_submit(
            origin(),
            {
                "city": "杭州",
                "dates": [(datetime.now(UTC) + timedelta(days=20)).date().isoformat()],
            },
        )
        with self.assertRaisesRegex(ToolError, "范围"):
            await g.execute(cmd, lambda: True)

    async def test_limit(self):
        g = gateway()
        resp = g.http.get.return_value.__aenter__.return_value
        resp.status = 429
        resp.headers = {"Retry-After": "30"}
        cmd = g.authorize_submit(origin(), {"city": "杭州"})
        for _ in range(2):
            with self.assertRaises(ToolError):
                await g.execute(cmd, lambda: True)
        self.assertEqual(g.http.get.call_count, 1)

    async def test_temperature_only_and_missing_field(self):
        g = gateway()

        async def fetch(url, p):
            if "name" in p:
                return {"results": [PLACE]}
            self.assertEqual(p["daily"], "temperature_2m_min,temperature_2m_max")
            raw = forecast(p)
            raw["daily"]["temperature_2m_min"] = [None]
            return raw

        g._get = fetch
        cmd = g.authorize_submit(origin(), {"city": "杭州", "field": "气温"})
        with self.assertRaisesRegex(ToolError, "没有所需"):
            await g.execute(cmd, lambda: True)

    def test_no_unconfirmed_fuzzy_hit(self):
        with self.assertRaises(ToolError):
            select_place({"results": [PLACE]}, WeatherArgs(city="苏州"))

    def test_region_and_empty_principal(self):
        with self.assertRaises(ValueError):
            Principal("x", "", 0)
        args = WeatherArgs(city="杭州", region="上海")
        self.assertEqual(
            select_place({"results": [dict(PLACE, admin1=None, admin2="上海市")]}, args).id, 1
        )
