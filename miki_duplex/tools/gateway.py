import asyncio
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from time import monotonic

import aiohttp
from pydantic import ValidationError

from .weather import (
    FIELDS,
    FORECAST,
    SEARCH,
    WEEK,
    Forecast,
    ToolError,
    WeatherArgs,
    parse_days,
    resolve,
    select_place,
    zone,
)


@dataclass(frozen=True)
class Principal:
    owner_id: str
    call_id: str
    lease_epoch: int

    def __post_init__(self):
        if not self.owner_id or not self.call_id or self.lease_epoch < 1:
            raise ValueError("invalid call principal")


@dataclass(frozen=True)
class Origin:
    binding_epoch: int
    input_seq: int
    request_id: str
    asked_at: datetime


@dataclass(frozen=True)
class Command:
    principal: Principal
    origin: Origin
    args: WeatherArgs
    auth_epoch: int


class ToolGateway:
    """One gateway per authenticated call; the model supplies neither identity nor endpoints."""

    def __init__(
        self,
        http: aiohttp.ClientSession,
        principal: Principal,
        active: Callable[[], bool],
        accepts: Callable[[Origin], bool],
        timezone: str,
    ):
        self.http = http
        # aiohttp 3.x retries a dropped keepalive GET by default. Only 06 owns retries.
        self.http._retry_connection = False
        self.principal = principal
        self.active = active
        self.accepts = accepts
        self.timezone = zone(timezone)
        self.auth_epoch = 1
        self.revoked = False
        self.on_revoke: Callable[[], None] = lambda: None
        self.cooldown = 0.0
        self.requests = deque()

    def check_input(self, origin: Origin):
        if not (
            self.principal.owner_id
            and self.active()
            and self.accepts(origin)
            and origin.request_id
            and origin.asked_at.tzinfo
        ):
            raise ToolError("这次请求已失效。")

    def get_datetime(self, origin: Origin, timezone: str = "") -> str:
        self.check_input(origin)
        tz = zone(timezone) if timezone else self.timezone
        dt = datetime.now(tz)
        return f"{dt:%Y年%m月%d日}，星期{WEEK[dt.weekday()]}，{dt:%H点%M分}（{tz.key}）。"

    def authorize_submit(self, origin: Origin, args: dict) -> Command:
        self.check_input(origin)
        if self.revoked:
            raise ToolError("天气服务未授权。")
        try:
            weather = WeatherArgs.model_validate(args)
        except ValidationError:
            raise ToolError("请确认城市、日期和要查询的天气项目。") from None
        return Command(self.principal, origin, weather, self.auth_epoch)

    def allowed(self, cmd: Command) -> bool:
        return (
            self.active()
            and not self.revoked
            and cmd.principal == self.principal
            and cmd.auth_epoch == self.auth_epoch
        )

    def revoke(self):
        self.revoked = True
        self.auth_epoch += 1
        self.on_revoke()

    async def _get(self, url, params):
        now = monotonic()
        while self.requests and self.requests[0] <= now - 60:
            self.requests.popleft()
        if now < self.cooldown or len(self.requests) >= 20:
            raise ToolError("天气查询太频繁，请稍后再试。")
        self.requests.append(now)
        async with self.http.get(
            url, params=params, allow_redirects=False, timeout=aiohttp.ClientTimeout(total=6)
        ) as response:
            if response.status in (401, 403):
                self.revoke()
                raise ToolError("天气服务授权已失效。")
            if response.status == 429:
                delay = response.headers.get("Retry-After", "")
                try:
                    seconds = (
                        float(int(delay))
                        if delay.isascii() and delay.isdigit()
                        else (parsedate_to_datetime(delay) - datetime.now(UTC)).total_seconds()
                    )
                except (ValueError, TypeError, OverflowError):
                    seconds = 60
                self.cooldown = max(self.cooldown, monotonic() + max(1, seconds))
                raise ToolError("天气服务达到查询限额，请稍后再试。")
            if response.status != 200:
                raise ToolError("天气服务暂不可用。")
            return await response.json()

    async def execute(
        self,
        cmd: Command,
        current: Callable[[], bool],
        on_dates: Callable[[tuple], None] | None = None,
    ) -> Forecast:
        def check():
            if not self.allowed(cmd) or not current():
                raise ToolError("这次查询已失效。")

        check()
        try:
            args = cmd.args
            raw = await self._get(SEARCH, {"name": args.city, "language": "zh", "count": 10})
            check()
            place = select_place(raw, args)
            tz = zone(place.timezone)
            then = cmd.origin.asked_at
            base = then.astimezone(tz).date()
            if then.astimezone(self.timezone).date() != base and any(
                not d[0].isdigit() for d in args.dates
            ):
                raise ToolError("两个地方的日期不同，请告诉我具体几月几日。")
            days = tuple(dict.fromkeys(resolve(d, base) for d in args.dates))
            today = datetime.now(tz).date()
            if min(days) < max(today - timedelta(days=1), min(today, base)) or max(
                days
            ) > today + timedelta(days=15):
                raise ToolError("日期超出可查询的天气预报范围。")
            if on_dates:
                on_dates(days)
            params = {
                "latitude": place.latitude,
                "longitude": place.longitude,
                "timezone": place.timezone,
                "start_date": min(days).isoformat(),
                "end_date": max(days).isoformat(),
                "daily": ",".join(FIELDS[args.field]),
            }
            raw = await self._get(FORECAST, params)
            check()
            data = parse_days(raw, days, args.field)
            now = datetime.now(UTC)
            return Forecast(place, data, args.field, now, now + timedelta(minutes=10))
        except (TimeoutError, asyncio.CancelledError, aiohttp.ClientConnectorError):
            raise
        except aiohttp.ClientError:
            raise ToolError("天气服务连接失败。") from None
        except (AttributeError, ValueError, TypeError, KeyError, OverflowError):
            raise ToolError("天气数据格式异常，暂时无法确认。") from None
