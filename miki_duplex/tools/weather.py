"""Read-only Open-Meteo adapter. Only public city names and forecast parameters leave the job."""

import math
import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field, field_validator

SEARCH = "https://geocoding-api.open-meteo.com/v1/search"
FORECAST = "https://api.open-meteo.com/v1/forecast"
CREDIT = "天气数据 Open-Meteo（中文摘要），地点 GeoNames"
WEEK = "一二三四五六日"
CONDITIONS = {
    0: "晴",
    1: "大致晴朗",
    2: "局部多云",
    3: "阴",
    45: "雾",
    48: "雾凇",
    51: "小毛毛雨",
    53: "毛毛雨",
    55: "较强毛毛雨",
    56: "冻毛毛雨",
    57: "冻毛毛雨",
    61: "小雨",
    63: "中雨",
    65: "大雨",
    66: "冻雨",
    67: "冻雨",
    71: "小雪",
    73: "中雪",
    75: "大雪",
    77: "雪粒",
    80: "小阵雨",
    81: "阵雨",
    82: "强阵雨",
    85: "阵雪",
    86: "强阵雪",
    95: "雷雨",
    96: "雷雨伴冰雹",
    99: "雷雨伴冰雹",
}
VARIABLES = {
    "weather_code": "wmo code",
    "temperature_2m_min": "°C",
    "temperature_2m_max": "°C",
    "precipitation_probability_max": "%",
}


FIELDS = {
    "天气": tuple(VARIABLES),
    "气温": ("temperature_2m_min", "temperature_2m_max"),
    "降水": ("precipitation_probability_max",),
}


class ToolError(Exception):
    """Only safe, speakable messages go here."""


class WeatherArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, frozen=True)
    city: str = Field(min_length=2, max_length=64, pattern=r"^[\w .·'\-]+$")
    region: str = Field(default="", max_length=48, pattern=r"^[\w .·'\-]*$")
    dates: tuple[str, ...] = Field(default=("今天",), min_length=1, max_length=7)
    field: Literal["天气", "气温", "降水"] = "天气"

    @field_validator("dates")
    @classmethod
    def valid_dates(cls, values):
        for v in values:
            if not re.fullmatch(
                r"今天|明天|后天|大后天|(?:本|这|下)?(?:周|星期)[一二三四五六日天]", v
            ):
                if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", v):
                    raise ValueError("请说清具体日期")
                date.fromisoformat(v)
        return tuple(dict.fromkeys(values))


def zone(name: str) -> ZoneInfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError, TypeError):
        raise ToolError("请确认时区。") from None


def resolve(expr: str, today: date) -> date:
    if expr[0].isdigit():
        return date.fromisoformat(expr)
    if expr in ("今天", "明天", "后天", "大后天"):
        return today + timedelta(days=("今天", "明天", "后天", "大后天").index(expr))
    delta = WEEK.index(expr[-1].replace("天", "日")) - today.weekday()
    if expr.startswith("下"):
        delta += 7
    elif not expr.startswith(("这", "本")):
        delta %= 7
    return today + timedelta(days=delta)


@dataclass(frozen=True)
class Place:
    id: int
    city: str
    latitude: float
    longitude: float
    timezone: str


def select_place(raw: dict, args: WeatherArgs) -> Place:
    hits = raw.get("results", [])
    if not isinstance(hits, list):
        raise TypeError

    def normalize(value):
        return re.sub("(?:省|市|自治区)$", "", value or "").casefold()

    if args.region:
        region = normalize(args.region)
        hits = [
            r
            for r in hits
            if region and region in {normalize(r.get(k)) for k in ("country", "admin1", "admin2")}
        ]
    exact = [r for r in hits if r["name"].casefold() == args.city.casefold()]
    hits = exact or [
        r
        for r in hits
        if r["name"].removesuffix("市").casefold() == args.city.removesuffix("市").casefold()
    ]
    if not hits:
        raise ToolError("没找到这个城市，请补充城市和地区。")
    if len(hits) != 1:
        candidates = list(dict.fromkeys(r.get("admin1") or r.get("country") for r in hits))
        if len(candidates) == 1:
            candidates = list(dict.fromkeys(r.get("admin2") for r in hits))
        labels = [s for s in candidates if isinstance(s, str) and re.fullmatch(r"[\w ·-]{1,24}", s)]
        if len(labels) == 2:
            raise ToolError(f"有同名地点，请确认是{labels[0]}还是{labels[1]}？")
        raise ToolError("有同名地点，请补充省份或地区。")
    row = hits[0]
    lat, lon = row["latitude"], row["longitude"]
    if (
        any(type(n) not in (int, float) for n in (lat, lon))
        or not (-90 <= lat <= 90 and -180 <= lon <= 180)
        or type(row["id"]) is not int
    ):
        raise ValueError
    try:
        return Place(row["id"], args.city, lat, lon, zone(row["timezone"]).key)
    except ToolError:
        raise ValueError("invalid provider timezone") from None


@dataclass(frozen=True)
class Day:
    day: date
    condition: str | None
    low: float | None
    high: float | None
    rain: int | None

    def describe(self, field: str) -> str:
        parts = []
        if field == "天气" and self.condition:
            parts.append(self.condition)
        if field != "降水" and self.low is not None and self.high is not None:
            parts.append(f"{self.low:g}到{self.high:g}摄氏度")
        if field != "气温" and self.rain is not None:
            parts.append(f"最高降水概率百分之{self.rain}")
        return f"{self.day.month}月{self.day.day}日，" + ("，".join(parts) or "暂无所需预报")


@dataclass(frozen=True)
class Forecast:
    place: Place
    days: tuple[Day, ...]
    field: str
    fetched_at: datetime
    expires_at: datetime
    source_id: str = "open-meteo"
    source_time: datetime | None = None

    def speech(self):
        return self.place.city + "，" + "。".join(d.describe(self.field) for d in self.days) + "。"


def parse_days(raw, wanted, field="天气"):
    fields = FIELDS[field]
    data = raw["daily"]
    times = data["time"]
    if not isinstance(times, list) or len(set(times)) != len(times):
        raise ValueError
    for key in fields:
        if key in data and (
            raw["daily_units"][key] != VARIABLES[key]
            or not isinstance(data[key], list)
            or len(data[key]) != len(times)
        ):
            raise ValueError
    out = []
    for day in wanted:
        if day.isoformat() not in times:
            raise ToolError("没有这个日期的预报。")
        i = times.index(day.isoformat())
        code, low, high, rain = (
            data[k][i] if k in fields and k in data else None for k in VARIABLES
        )
        for val in (code, low, high, rain):
            if val is not None and (type(val) not in (int, float) or not math.isfinite(val)):
                raise ValueError
        if rain is not None and not 0 <= rain <= 100:
            raise ValueError
        if low is not None and high is not None and low > high:
            raise ValueError
        if (
            (field == "气温" and (low is None or high is None))
            or (field == "降水" and rain is None)
            or (
                field == "天气"
                and code not in CONDITIONS
                and (low is None or high is None)
                and rain is None
            )
        ):
            raise ToolError("这一天没有所需的预报数据。")
        out.append(Day(day, CONDITIONS.get(code), low, high, rain))
    return tuple(out)
