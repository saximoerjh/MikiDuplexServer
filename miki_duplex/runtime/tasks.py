"""One registry per call. Only network work yields control to the event loop."""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from uuid import uuid4

import aiohttp

from ..tools.gateway import Command, Origin, ToolGateway
from ..tools.weather import Forecast, ToolError


@dataclass(frozen=True)
class Ref:
    query_ref: str
    task_id: str
    version: int


@dataclass(frozen=True)
class Receipt:
    ref: Ref
    state: str


@dataclass
class Record:
    ref: Ref
    command: Command
    deadline: float
    state: str = "running"
    result: Forecast | None = None
    error: str = ""
    dates: tuple[date, ...] = ()


@dataclass
class TaskStore:
    """Per-job state. Timers, queues and sockets stay with the live registry."""

    current: dict[str, Record] = field(default_factory=dict)
    receipts: dict[str, tuple[tuple, Ref]] = field(default_factory=dict)


class TaskRegistry:
    def __init__(self, gateway: ToolGateway, *, parallel=3, capacity=8, timeout=15.0):
        if min(parallel, capacity, timeout) <= 0:
            raise ValueError("positive limits required")
        self.gateway = gateway
        self.parallel = parallel
        self.timeout = timeout
        self.store = TaskStore()
        self.current = self.store.current
        self.receipts = self.store.receipts
        self.timers: dict[Ref, asyncio.TimerHandle] = {}
        self.runners: dict[Ref, asyncio.Task] = {}
        self.completed = asyncio.Queue[Ref](capacity)
        self.reserved = 0
        self.on_change: Callable[[Receipt], None] = lambda r: None
        self.on_remove: Callable[[Ref], None] = lambda r: None
        self.closed = False
        gateway.on_revoke = self.revoke

    def _update(self, r: Record, state: str):
        r.state = state
        try:
            self.on_change(Receipt(r.ref, state))
        except Exception:  # noqa: BLE001 - presentation failures must not consume capacity
            logging.getLogger(__name__).warning("Dropped task notification")

    def _remove(self, r: Record, state: str):
        if timer := self.timers.pop(r.ref, None):
            timer.cancel()
        if r.state == "running":
            self.reserved -= 1
        r.result = None
        r.error = ""
        self._update(r, state)
        try:
            self.on_remove(r.ref)
        finally:
            if runner := self.runners.get(r.ref):
                runner.cancel()

    def _valid(self, r: Record):
        return (
            not self.closed
            and self.current.get(r.ref.query_ref) is r
            and self.gateway.allowed(r.command)
        )

    def lookup(self, ref: Ref) -> Record | None:
        r = self.current.get(ref.query_ref)
        if not r or r.ref != ref or not self._valid(r):
            return None
        if r.state == "running" and asyncio.get_running_loop().time() >= r.deadline:
            self._timeout(r)
        if r.result and r.result.expires_at <= datetime.now(UTC):
            self._remove(r, "expired")
        return r

    def target(self, key: str, version: int) -> Record:
        r = self.current.get(key)
        if not r or not self.lookup(r.ref):
            raise ToolError("请确认要操作哪一个查询。")
        if version != r.ref.version:
            raise ToolError(f"查询已更新到第{r.ref.version}版，请先确认。")
        return r

    def _duplicate(self, origin: Origin, fingerprint: tuple):
        self.gateway.check_input(origin)
        if self.closed or self.gateway.revoked:
            raise ToolError("查询未授权。")
        previous = self.receipts.get(origin.request_id)
        if previous:
            fp, ref = previous
            if fp != fingerprint:
                raise ToolError("请求编号冲突。")
            if not ref.task_id:
                return Receipt(ref, "busy")
            r = self.lookup(ref)
            return Receipt(ref, r.state if r else "superseded")
        if len(self.receipts) >= 1024:
            raise ToolError("本次通话的查询已达上限。")

    def _same(self, r, cmd):
        if r.command.args != cmd.args:
            return False
        if all(d[0].isdigit() for d in cmd.args.dates):
            return True
        # Before geocoding, reuse relative dates only within the same local day.
        tz = self.gateway.timezone
        return (
            r.command.origin.asked_at.astimezone(tz).date()
            == cmd.origin.asked_at.astimezone(tz).date()
        )

    def submit(
        self, cmd: Command, *, query_ref="", base_version=0, refresh=False, keep_dates=False
    ) -> Receipt:
        if not self.gateway.allowed(cmd):
            raise ToolError("查询未授权。")
        fp = (
            cmd.args,
            query_ref,
            base_version,
            refresh,
            keep_dates,
            cmd.origin.binding_epoch,
            cmd.origin.input_seq,
        )
        if receipt := self._duplicate(cmd.origin, fp):
            return receipt
        old = None
        if query_ref:
            old = self.target(query_ref, base_version)
            if keep_dates:
                dates = tuple(d.isoformat() for d in old.dates) or old.command.args.dates
                cmd = replace(
                    cmd,
                    args=cmd.args.model_copy(update={"dates": dates}),
                    origin=replace(cmd.origin, asked_at=old.command.origin.asked_at),
                )
        elif base_version or keep_dates or refresh:
            raise ToolError("请确认是哪次查询。")
        if not old:
            old = next(
                (
                    r
                    for r in self.current.values()
                    if self._same(r, cmd) and self.lookup(r.ref) and r.state in ("running", "ready")
                ),
                None,
            )
        if old and not refresh and old.state in ("ready", "running"):
            a, b = old.command.args, cmd.args
            if self._same(old, cmd) or (
                keep_dates and (a.city, a.region, a.field) == (b.city, b.region, b.field)
            ):
                self.receipts[cmd.origin.request_id] = (fp, old.ref)
                return Receipt(old.ref, old.state)
        if not old and len(self.current) >= 64:
            raise ToolError("本次通话的查询数量已达上限。")
        if old:
            self._remove(old, "superseded")
        busy = (
            sum(not t.done() for t in self.runners.values()) >= self.parallel
            or self.reserved >= self.completed.maxsize
        )
        if busy and not old:
            ref = Ref("", "", 0)
            self.receipts[cmd.origin.request_id] = (fp, ref)
            return Receipt(ref, "busy")
        ref = Ref(query_ref or f"q{len(self.current) + 1}", uuid4().hex, base_version + 1)
        loop = asyncio.get_running_loop()
        r = Record(ref, cmd, loop.time() + self.timeout, state="busy")
        self.current[ref.query_ref] = r
        self.receipts[cmd.origin.request_id] = (fp, ref)
        if busy:
            self._update(r, "busy")
            return Receipt(ref, "busy")
        self.reserved += 1
        self._update(r, "running")
        self.timers[ref] = loop.call_at(r.deadline, self._timeout, r)
        task = loop.create_task(self._run(r))
        self.runners[ref] = task
        task.add_done_callback(lambda _: self.runners.pop(ref, None))
        return Receipt(ref, "running")

    def cancel(self, origin: Origin, query_ref: str, base_version: int):
        fp = ("cancel", query_ref, base_version, origin.binding_epoch, origin.input_seq)
        if receipt := self._duplicate(origin, fp):
            return receipt
        r = self.target(query_ref, base_version)
        self.receipts[origin.request_id] = (fp, r.ref)
        if r.state in ("ready", "running"):
            self._remove(r, "cancelled")
        return Receipt(r.ref, r.state)

    def _timeout(self, r):
        if r.state == "running":
            self._finish(r, "timed_out", error="天气查询超时了。")
            if runner := self.runners.get(r.ref):
                runner.cancel()

    def _finish(self, r, state, result=None, error=""):
        if r.state != "running":
            return
        if not self._valid(r):
            self._remove(r, "invalid")
            return
        if state != "timed_out" and asyncio.get_running_loop().time() >= r.deadline:
            self._timeout(r)
            return
        self.timers.pop(r.ref).cancel()
        r.result, r.error = result, error
        self._update(r, state)
        self.completed.put_nowait(r.ref)
        if result:
            remaining = (result.expires_at - datetime.now(UTC)).total_seconds()
            self.timers[r.ref] = asyncio.get_running_loop().call_later(
                max(0, remaining), self._remove, r, "expired"
            )

    async def _run(self, r: Record):
        def valid():
            return (
                r.state == "running"
                and self._valid(r)
                and asyncio.get_running_loop().time() < r.deadline
            )

        def save_dates(days):
            r.dates = days

        try:
            for attempt in range(2):
                try:
                    result = await self.gateway.execute(r.command, valid, save_dates)
                    self._finish(r, "ready", result)
                    break
                except aiohttp.ClientConnectorError as exc:
                    if attempt or isinstance(exc, aiohttp.ClientSSLError) or not valid():
                        raise ToolError("天气服务连接失败。") from None
        except TimeoutError:
            self._finish(r, "timed_out", error="天气查询超时了。")
        except ToolError as exc:
            self._finish(r, "failed", error=str(exc))
        except Exception:  # noqa: BLE001 - contain provider bugs without exposing raw exceptions
            self._finish(r, "failed", error="暂时无法查询天气。")

    async def take(self):
        ref = await self.completed.get()
        self.completed.task_done()
        self.reserved -= 1
        return ref

    def revoke(self):
        for r in self.current.values():
            self._remove(r, "revoked")

    async def close(self):
        self.closed = True
        for r in self.current.values():
            self._remove(r, "closed")
        if self.runners:
            await asyncio.wait(list(self.runners.values()), timeout=2)
        while not self.completed.empty():
            await self.take()
        self.current.clear()
        self.receipts.clear()
