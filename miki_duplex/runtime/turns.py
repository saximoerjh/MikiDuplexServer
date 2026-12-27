"""Speaking decisions are synchronous; the SDK owns playout and interruption recovery."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from ..tools.gateway import Origin
from ..tools.weather import ToolError
from .tasks import Ref, TaskRegistry

if TYPE_CHECKING:
    from livekit.agents import SpeechHandle


@dataclass
class Speech:
    handle: "SpeechHandle"
    epoch: int
    covered: tuple[int, ...]
    ref: Ref | None = None


class TurnController:
    def __init__(
        self,
        registry: TaskRegistry,
        binding_epoch: int,
        say: Callable,
        ready: Callable[[], bool],
        *,
        ack_window=0.4,
    ):
        self.tasks = registry
        registry.on_remove = self.withdraw
        self.binding = binding_epoch
        self.say = say
        self.ready = ready
        self.idle = lambda: True
        self.ack_window = ack_window
        self.sequence = 0
        self.unsettled: dict[int, datetime] = {}
        self.windows: dict[int, asyncio.TimerHandle] = {}
        self.foreground: dict[str, Speech] = {}
        self.pending: dict[Ref, None] = {}
        self.delivery: dict[Ref, str] = {}
        self.on_delivery: Callable[[Ref, str], None] = lambda ref, state: None
        self.on_end: Callable[[str, str], None] = lambda uid, state: None
        self.frozen = False
        self.hold = False
        self.submitting: Ref | None = None

    def start(self, epoch: int) -> int | None:
        if epoch != self.binding or self.frozen:
            return None
        self.sequence += 1
        self.unsettled[self.sequence] = datetime.now(UTC)
        return self.sequence

    def origin(self, seq: int, request_id: str):
        if seq not in self.unsettled:
            raise ToolError("输入已失效。")
        return Origin(self.binding, seq, request_id, self.unsettled[seq])

    def accepts(self, o: Origin):
        return (
            not self.frozen
            and o.binding_epoch == self.binding
            and o.input_seq in self.unsettled
            and o.input_seq not in self.windows
        )

    def filtered_ack(self, seq: int, epoch: int):
        if epoch == self.binding and seq in self.unsettled and seq not in self.windows:
            self.windows[seq] = asyncio.get_running_loop().call_later(
                self.ack_window, self.settle, (seq,), epoch
            )

    def settle(self, covered: tuple[int, ...], epoch: int):
        if self.binding != epoch:
            return
        for seq in covered:
            self.unsettled.pop(seq, None)
            if timer := self.windows.pop(seq, None):
                timer.cancel()
        self.pump()

    def track(self, handle: "SpeechHandle", epoch: int, covered: tuple[int, ...] = ()):
        if self.frozen or epoch != self.binding:
            handle.interrupt(force=True)
            return
        if handle.id in self.foreground:
            return
        self.foreground[handle.id] = Speech(handle, epoch, covered, self.submitting)
        handle.add_done_callback(self._done)

    def _done(self, handle):
        speech = self.foreground.get(handle.id)
        if not speech or speech.handle is not handle:
            return
        self.foreground.pop(handle.id)
        state = (
            "interrupted" if handle.interrupted else "failed" if handle.exception() else "finished"
        )
        self.on_end(handle.id, state)
        if speech.ref in self.delivery:
            self._mark(speech.ref, state)
        self.settle(speech.covered, speech.epoch)

    def _mark(self, ref, state):
        self.delivery[ref] = state
        self.on_delivery(ref, state)

    def withdraw(self, ref: Ref):
        self.pending.pop(ref, None)
        self.delivery.pop(ref, None)
        for speech in list(self.foreground.values()):
            if speech.ref == ref:
                speech.handle.interrupt(force=True)

    def freeze(self):
        self.frozen = True

    def change_binding(self, epoch: int):
        if epoch <= self.binding:
            raise ValueError("binding epoch must advance")
        self.freeze()
        self.clear_inputs()
        for ref in list(self.pending):
            if self.delivery.get(ref) == "requested":
                self.pending.pop(ref)
                self._mark(ref, "interrupted")
        self.binding = epoch

    def clear_inputs(self):
        self.hold = False
        self.unsettled.clear()
        for timer in self.windows.values():
            timer.cancel()
        self.windows.clear()
        for uid, speech in list(self.foreground.items()):
            self.foreground.pop(uid)
            speech.handle.interrupt(force=True)
            self.on_end(uid, "interrupted")
            if speech.ref in self.delivery:
                self._mark(speech.ref, "interrupted")

    def resume(self):
        self.frozen = False
        self.pump()

    async def consume(self):
        while True:
            self.offer(await self.tasks.take())

    def offer(self, ref: Ref):
        if ref in self.delivery:
            return
        r = self.tasks.lookup(ref)
        if r and (r.result or r.error):
            self.pending[ref] = None
            self._mark(ref, "pending")
            self.pump()

    def replay(self, origin: Origin, key: str, version: int):
        self.tasks.gateway.check_input(origin)
        r = self.tasks.target(key, version)
        if r.state == "running":
            return "还在查询。"
        if r.state != "ready" or not r.result:
            raise ToolError("现在没有有效结果，需要重新查询。")
        if not self.accepts(origin) or not self.ready_to_submit():
            raise ToolError("当前设备还不能接收播报。")
        self.pending.pop(r.ref, None)
        # Let the active SDK tool invocation finish before submitting the verified reply.
        self._mark(r.ref, "requested")
        self.pending = {r.ref: None, **self.pending}
        self.pump()
        return None

    def ready_to_submit(self):
        return not self.frozen and self.ready()

    def pump(self):
        if (
            self.hold
            or not self.idle()
            or self.foreground
            or self.unsettled
            or self.submitting
            or not self.ready_to_submit()
        ):
            return
        while self.pending:
            ref = next(iter(self.pending))
            self.pending.pop(ref)
            r = self.tasks.lookup(ref)
            if not r or not (r.result or r.error):
                continue
            self._mark(ref, "submitted")
            self.submitting = ref
            try:
                self.track(self.say(r.result.speech() if r.result else r.error), self.binding)
            except Exception:  # noqa: BLE001 - delivery is uncertain, do not repeat it
                self._mark(ref, "failed")
                return
            finally:
                self.submitting = None
            if self.foreground:
                return
