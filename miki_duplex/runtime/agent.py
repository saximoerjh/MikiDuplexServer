import asyncio
import re
from collections.abc import Callable
from contextlib import aclosing
from typing import Literal

import aiohttp
from livekit.agents import (
    Agent,
    AgentSession,
    APIError,
    RunContext,
    StopResponse,
    function_tool,
    llm,
)
from livekit.agents.llm.utils import function_arguments_to_pydantic_model
from livekit.agents.voice import SessionConnectOptions
from pydantic import ValidationError

from ..adapters.models import Models, Segment
from ..adapters.tts import ONCE
from ..room.events import RoomEvents
from ..tools.gateway import ToolGateway
from ..tools.weather import ToolError
from .listening import acknowledgement, segments
from .session import SessionStore
from .tasks import TaskRegistry
from .turns import TurnController

INSTRUCTIONS = """你是弥希（Miki），用自然、轻松的中文接话。说一两句适合朗读的短句，不写旁白、动作或 Markdown。
日期时间用 get_datetime。天气只能调用 get_city_forecast，城市和日期不清先问，日期沿用原话或明确的公历日期。
工具调用前不要先开口。工具负责说回执和结果，不能自行猜测、复述天气数据或念出内部编号。
新查询省略 query_ref 和 base_version。改口沿用当前查询引用和版本，只给变更的参数。多条指代不明用 clarify_query 先问。
用户要求重查才 refresh。用户复述、追问结果或取消查询时用 manage_forecast，不能把停止说话当作取消查询。"""


def make_session(models: Models, vad):
    return AgentSession(
        stt=models.stt,
        llm=models.llm,
        tts=models.tts,
        vad=vad,
        turn_handling={
            "turn_detection": "vad",
            "preemptive_generation": {"enabled": False},
            "interruption": {
                "mode": "vad",
                "enabled": True,
                "min_duration": 0.5,
                "min_words": 0,
                "resume_false_interruption": True,
                "false_interruption_timeout": 2.0,
            },
        },
        conn_options=SessionConnectOptions(
            stt_conn_options=ONCE, llm_conn_options=ONCE, tts_conn_options=ONCE
        ),
        tts_text_transforms=["filter_emoji"],
        user_away_timeout=None,
        transcription_timeout=12,
    )


class MikiAgent(Agent):
    def __init__(
        self,
        models: Models,
        session: AgentSession,
        detector,
        events: RoomEvents,
        http: aiohttp.ClientSession,
        timezone: str,
        epoch: int,
        active: Callable,
        source: Callable,
        can_hear: Callable,
    ):
        super().__init__(instructions=INSTRUCTIONS)
        self.models = models
        self.front = session
        self.detector = detector
        self.events = events
        self.source = source
        self.gateway = ToolGateway(
            http, events.principal, active, lambda o: self.turns.accepts(o), timezone
        )
        self.registry = TaskRegistry(self.gateway)
        self.turns = TurnController(
            self.registry, epoch, self._say, lambda: active() and can_hear()
        )
        self.turns.idle = lambda: (
            session.user_state != "speaking" and session.agent_state == "listening"
        )
        self.registry.on_change = events.update_task
        self.turns.on_delivery = events.delivery
        self.checkpoint = SessionStore()
        self.turns.on_end = self._ended
        self.finalized: list[int] = []
        self.covered = ()
        session.on("speech_created", self._created)
        session.on("agent_state_changed", self._state)
        session.on("user_state_changed", self._state)
        self.consumer = asyncio.create_task(self.turns.consume())

    def _say(self, text):
        return self.front.say(text, allow_interruptions=True, add_to_chat_ctx=False)

    def _ended(self, uid, state):
        self.events.speech_end(uid, state)
        if state in ("finished", "interrupted") and self.gateway.active() and not self.turns.frozen:
            self.checkpoint.save(self.front.history, uid, state)

    def _state(self, _):
        self.turns.pump()

    def _created(self, event):
        covered = ()
        if event.source == "generate_reply":
            covered, self.covered = self.covered, ()
        self.turns.track(event.speech_handle, self.turns.binding, covered)

    def playback(self, _):
        h = self.front.current_speech
        if h and (speech := self.turns.foreground.get(h.id)) and not h.interrupted:
            self.events.speech_start(h.id, speech.epoch)

    def statement(self):
        if self.events.speech_id:
            s = self.turns.foreground.get(self.events.speech_id)
            if s and s.ref:
                r = self.registry.lookup(s.ref)
                return bool(r and r.result)
        return self.events.spoken.endswith(("。", "！", "!", "."))

    def _valid(self, s: Segment):
        return (
            self.gateway.active()
            and self.source() == (s.binding_epoch, s.track_sid)
            and s.binding_epoch == self.turns.binding
            and not self.turns.frozen
            and s.input_seq in self.turns.unsettled
        )

    async def stt_node(self, audio, model_settings):
        async with aclosing(segments(audio, self.detector, self)) as heard:
            async for src, frames, duration, overlap, statement in heard:
                seq, epoch = src.input_seq, src.binding_epoch
                try:
                    event = await self.models.recognize(frames, src, self._valid)
                except (APIError, TimeoutError):
                    if self._valid(src):
                        self.turns.hold = True
                        self._say("刚才没听清，请再说一次。")
                    self.turns.settle((seq,), epoch)
                    continue
                text = event.alternatives[0].text.strip() if event and event.alternatives else ""
                if not text or not self._valid(src):
                    self.turns.settle((seq,), epoch)
                    continue
                if acknowledgement(text, duration, overlap, statement):
                    self.turns.filtered_ack(seq, epoch)
                    continue
                self.events.user_text(seq, text, epoch)
                if re.fullmatch("停[。！!，,]*", text):
                    self.front.interrupt(force=True)
                    self.turns.settle((seq,), epoch)
                    continue
                self.finalized.append(seq)
                yield event

    async def on_user_turn_completed(self, turn_ctx, new_message):
        if not self.finalized or self.turns.frozen:
            raise StopResponse
        self.turns.hold = False
        self.covered = tuple(self.finalized)
        self.finalized.clear()

    async def llm_node(self, chat_ctx, tools, model_settings):
        epoch = self.turns.binding
        view = chat_ctx.copy(exclude_function_call=True)
        refs = []
        for k, r in self.registry.current.items():
            if (
                r.state not in ("running", "ready", "failed", "timed_out")
                or not self.registry.lookup(r.ref)
                or r.state == "expired"
            ):
                continue
            args = r.command.args
            dates = "、".join(d.isoformat() for d in r.dates) or "、".join(args.dates)
            refs.append(
                f"{k} 第{r.ref.version}版 {r.state} 地点「{args.region}{args.city}」 日期{dates}"
            )
        if refs:
            view.items.insert(
                0,
                llm.ChatMessage(
                    role="system", content=["当前查询，仅供工具选择。" + "；".join(refs)]
                ),
            )
        try:
            async for chunk in self.models.chat(
                view, tools, tool_choice=model_settings.tool_choice
            ):
                if epoch != self.turns.binding or self.turns.frozen or not self.gateway.active():
                    return
                for call in chunk.delta.tool_calls if chunk.delta else ():
                    tool = next((t for t in tools if t.info.name == call.name), None)
                    if not tool:
                        yield "这个操作我现在不能做。"
                        return
                    try:
                        function_arguments_to_pydantic_model(tool).model_validate_json(
                            call.arguments, strict=True, extra="forbid"
                        )
                    except ValidationError:
                        yield "请再确认一下查询条件。"
                        return
                yield chunk
        except (TimeoutError, APIError):
            if epoch == self.turns.binding and not self.turns.frozen and self.gateway.active():
                yield "刚才的回答没能完成。"

    async def tts_node(self, text, model_settings):
        epoch = self.turns.binding
        try:
            async with aclosing(Agent.default.tts_node(self, text, model_settings)) as stream:
                async for frame in stream:
                    if (
                        epoch != self.turns.binding
                        or self.turns.frozen
                        or not self.gateway.active()
                    ):
                        return
                    yield frame
        except (APIError, TimeoutError):
            if epoch == self.turns.binding:
                self.events.publish("speech.failed", reason="synthesis_incomplete")
            raise

    def _origin(self, context):
        h = context.speech_handle
        speech = self.turns.foreground.get(h.id)
        if (
            not speech
            or speech.handle is not h
            or h.interrupted
            or not speech.covered
            or speech.epoch != self.turns.binding
        ):
            raise StopResponse
        seq = speech.covered[-1]
        origin = self.turns.origin(seq, f"{seq}.{context.function_call.call_id}")
        self.gateway.check_input(origin)
        return origin

    def _reply(self, message):
        if message and self.turns.ready_to_submit():
            self._say(message)
        raise StopResponse

    @function_tool
    async def get_datetime(self, context: RunContext, timezone: str = ""):
        """读出当前日期、星期和时间。只有用户明确指定才传 IANA 时区。"""
        try:
            self._reply(self.gateway.get_datetime(self._origin(context), timezone))
        except ToolError as exc:
            self._reply(str(exc))

    @function_tool
    async def clarify_query(self, context: RunContext):
        """改口或复述指代不清时先澄清。"""
        self._origin(context)
        self.turns.hold = True
        self._reply("你指的是哪一个城市、哪一天的查询？")

    @function_tool
    async def get_city_forecast(
        self,
        context: RunContext,
        city: str = "",
        region: str = "",
        dates: list[str] | None = None,
        field: Literal["天气", "气温", "降水"] | None = None,
        query_ref: str = "",
        base_version: int = 0,
        refresh: bool = False,
    ):
        """提交或修改天气查询。日期列表可用明天、周五或 YYYY-MM-DD。省份传 region。只改地点时省略日期。"""
        try:
            o = self._origin(context)
            if query_ref:
                old = self.registry.target(query_ref, base_version).command.args
                if not city or city == old.city:
                    city, region = old.city, region or old.region
                field = field or old.field
            args = {"city": city, "region": region, "field": field or "天气"}
            if dates is not None:
                args["dates"] = dates
            cmd = self.gateway.authorize_submit(o, args)
            receipt = self.registry.submit(
                cmd,
                query_ref=query_ref,
                base_version=base_version,
                refresh=refresh,
                keep_dates=bool(query_ref and dates is None),
            )
            self.turns.hold = False
            if receipt.state == "ready":
                self._reply(self.turns.replay(o, receipt.ref.query_ref, receipt.ref.version))
            if receipt.state == "running":
                self._reply("好，我帮你查一下。")
            if receipt.state == "busy":
                self._reply("查询正忙，这次没有受理。")
            self._reply("这次查询已经结束了。")
        except ToolError as exc:
            self.turns.hold = True
            self._reply(str(exc))

    @function_tool
    async def manage_forecast(
        self,
        context: RunContext,
        action: Literal["replay", "cancel"],
        query_ref: str,
        base_version: int,
    ):
        """按当前引用和版本查询进度、复述或明确取消查询。"""
        try:
            o = self._origin(context)
            if action == "cancel":
                receipt = self.registry.cancel(o, query_ref, base_version)
                message = "已取消查询。" if receipt.state == "cancelled" else "查询已经结束。"
            else:
                message = self.turns.replay(o, query_ref, base_version)
            self.turns.hold = False
            self._reply(message)
        except ToolError as exc:
            self._reply(str(exc))

    def reset_input(self):
        self.front.clear_user_turn()
        self.covered = ()
        self.finalized.clear()
        active = {seq for s in self.turns.foreground.values() for seq in s.covered}
        self.turns.settle(tuple(set(self.turns.unsettled) - active), self.turns.binding)

    async def shutdown(self):
        self.turns.freeze()
        self.turns.clear_inputs()
        self.consumer.cancel()
        await asyncio.gather(self.consumer, return_exceptions=True)
        await self.registry.close()
        self.checkpoint.clear()
