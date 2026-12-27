import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from time import monotonic

from ..runtime.tasks import Receipt, Ref
from ..tools.gateway import Principal
from .avatar import AvatarController

RPC = "miki.get_state"
LIMIT = 15 * 1024


@dataclass(frozen=True)
class Destination:
    identity: str
    binding_epoch: int


def encode(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class RoomEvents:
    def __init__(self, local, principal: Principal, recipient: Callable[[], Destination | None]):
        self.local = local
        self.principal = principal
        self.recipient = recipient
        self.media = {
            "media_seq": 0,
            "input_subscribed": False,
            "input_track_sid": "",
            "output_subscribed": False,
        }
        self.tasks = {}
        self.task_seq = 0
        self.avatar = AvatarController(self.publish)
        self.sends: set[asyncio.Task] = set()
        self.fragment = 0
        self.speech_id = None
        self.spoken = ""
        self.closed = False
        local.register_rpc_method(RPC, self.snapshot)

    def _dest(self):
        d = None if self.closed else self.recipient()
        return d if d and d.identity and d.binding_epoch > 0 else None

    def _scope(self, d):
        return {
            "call_id": self.principal.call_id,
            "lease_epoch": self.principal.lease_epoch,
            "binding_epoch": d.binding_epoch,
        }

    def snapshot(self, request) -> str:
        d = self._dest()
        if not d or request.caller_identity != d.identity or len(request.payload.encode()) > LIMIT:
            return "{}"
        rows = sorted(
            self.tasks.values(), key=lambda row: row["state"] not in ("running", "succeeded")
        )
        state = dict(
            **self._scope(d), media=self.media, task_seq=self.task_seq, tasks=rows, truncated=False
        )
        body = encode(state)
        while len(body.encode()) > LIMIT and rows:
            rows.pop()
            state["truncated"] = True
            body = encode(state)
        return body if self._dest() == d and len(body.encode()) <= LIMIT else "{}"

    def update_media(self, output: bool, input_sid: str = ""):
        self.media = {
            "media_seq": self.media["media_seq"] + 1,
            "output_subscribed": output,
            "input_subscribed": bool(input_sid),
            "input_track_sid": input_sid,
        }
        self.publish("call.state", **self.media)

    def update_task(self, receipt: Receipt):
        row = dict(
            **asdict(receipt.ref), state="succeeded" if receipt.state == "ready" else receipt.state
        )
        old = self.tasks.get(receipt.ref.query_ref)
        if old:
            if receipt.ref.version < old["version"]:
                return
            if receipt.ref.version == old["version"]:
                if (
                    old["task_id"] != receipt.ref.task_id
                    or old["state"] == row["state"]
                    or row["state"] == "running"
                ):
                    return
                if old["state"] != "running" and row["state"] in (
                    "succeeded",
                    "failed",
                    "timed_out",
                ):
                    return
                if "delivery" in old:
                    row["delivery"] = old["delivery"]
        self._task(row)

    def delivery(self, ref: Ref, state: str):
        row = self.tasks.get(ref.query_ref)
        if row and row["task_id"] == ref.task_id and row["version"] == ref.version:
            self._task(dict(row, delivery=state))

    def _task(self, row):
        self.tasks[row["query_ref"]] = row
        self.task_seq += 1
        self.publish("task.updated", task_seq=self.task_seq, task=row)

    def publish(self, kind, *, text=None, expires=None, **data):
        if not (d := self._dest()) or (len(self.sends) >= 48 and kind in ("caption", "avatar.cue")):
            return
        event = dict(**self._scope(d), type=kind, **data)
        task = asyncio.create_task(self._send(d, event, text, expires))
        self.sends.add(task)
        task.add_done_callback(self.sends.discard)

    async def _send(self, d, event, text, expires):
        if d != self._dest():
            return
        kind = event["type"]
        if expires:
            target = event["target"]
            remaining = int((expires - monotonic()) * 1000)
            if (
                remaining <= 0
                or self.avatar.current.get(target["target_kind"]) != target["target_id"]
            ):
                return
            event["ttl_ms"] = remaining
        try:
            async with asyncio.timeout(2):
                if text is not None:
                    await self.local.send_text(
                        text,
                        topic="miki.caption",
                        destination_identities=[d.identity],
                        attributes={k: str(v) for k, v in event.items()},
                    )
                else:
                    await self.local.publish_data(
                        encode(event),
                        topic="miki.events",
                        reliable=kind != "avatar.cue",
                        destination_identities=[d.identity],
                    )
        except Exception:  # noqa: BLE001 - network errors are recovered via read-only snapshots
            logging.getLogger(__name__).warning("Dropped directed event %s", kind)

    def current(self, epoch):
        return bool((d := self._dest()) and epoch == d.binding_epoch)

    def user_start(self, seq: int, epoch: int):
        if not self.current(epoch):
            return
        self.avatar.begin("turn", str(seq))

    def user_text(self, seq: int, text: str, epoch: int):
        if not self.current(epoch):
            return
        target = str(seq)
        self.publish("caption", text=text, side="user", turn_id=target, fragment=1)
        self.avatar.consider("turn", target, text)

    def speech_start(self, uid: str, epoch: int):
        if not self.current(epoch):
            return
        if self.speech_id == uid:
            return
        self.avatar.cancel("turn")
        self.avatar.begin("utterance", uid)
        self.speech_id = uid
        self.fragment = 0
        self.spoken = ""
        self.publish("speech.started", utterance_id=uid)

    def spoken_text(self, uid: str, text: str):
        if uid and uid == self.speech_id and text:
            self.fragment += 1
            self.publish(
                "caption", text=text, side="miki", utterance_id=uid, fragment=self.fragment
            )
            self.spoken = (self.spoken + text)[:160]
            if text.endswith(("。", "！", "!", "？", "?")):
                self.avatar.consider("utterance", uid, self.spoken)

    def speech_end(self, uid, state):
        if uid == self.speech_id:
            self.speech_id = None
            self.avatar.cancel("utterance")
            self.publish("speech.ended", utterance_id=uid, state=state)

    def reset(self):
        self.media.update(
            output_subscribed=False,
            input_subscribed=False,
            input_track_sid="",
            media_seq=self.media["media_seq"] + 1,
        )
        self.speech_id = None
        self.spoken = ""
        self.avatar.current.clear()
        self.avatar.sent.clear()
        for t in list(self.sends):
            t.cancel()

    async def close(self):
        if not self.closed:
            self.closed = True
            self.local.unregister_rpc_method(RPC)
            self.reset()
            await asyncio.gather(*self.sends, return_exceptions=True)
