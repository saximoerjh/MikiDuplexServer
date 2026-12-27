"""Optional semantic cues. Lip sync and rendering are local to the desktop."""

import asyncio
import re
from collections.abc import Callable
from time import monotonic
from typing import Protocol

ACTIONS = {
    "smile": {"expression": "smile", "gesture": "none", "intensity": 0.35},
    "nod": {"expression": "neutral", "gesture": "nod", "intensity": 0.4},
}


class AvatarPolicy(Protocol):
    def decide(self, side: str, text: str) -> str | None: ...


class RulePolicy:
    def decide(self, side, text):
        s = re.sub(r"\s+", "", text.casefold())
        if re.search(
            r"没|不|无|又|但|可惜|如果|要是|假设|拒|失败|错过|取消|朋友|别人|他说|她说|‘|“|[?？\"]",
            s,
        ):
            return None
        if side == "turn" and re.fullmatch(
            r"(?:哈哈[，,！!]?)?我(?:终于)?(?:拿到(?:了)?offer|被录取|通过了面试|考上了大学)了?[。!！]*",
            s,
        ):
            return "smile"
        if side == "utterance" and re.fullmatch(
            r"(?:太棒了[！!，,。]?)?(?:恭喜你|恭喜呀|太棒了)[啊呀啦]?[！!。]*", s
        ):
            return "nod"
        return None


class AvatarController:
    def __init__(self, publish: Callable, policy: AvatarPolicy | None = None):
        self.policy = policy or RulePolicy()
        self.publish = publish
        self.current: dict[str, str] = {}
        self.last_fired: dict[tuple, float] = {}
        self.sent = set()

    def begin(self, side, target):
        if target != self.current.get(side):
            self.cancel(side)
            self.current[side] = target

    def consider(self, side, target, text):
        if self.current.get(side) == target and side not in self.sent:
            asyncio.get_running_loop().call_soon(
                self._decide, side, target, text, monotonic() + 1.2
            )

    def _decide(self, side, target, text, expires):
        if self.current.get(side) != target or side in self.sent:
            return
        try:
            label = self.policy.decide(side, text)
        except Exception:  # noqa: BLE001 - optional hint, no voice-path failure
            return
        now = monotonic()
        if (
            label not in ACTIONS
            or now >= expires
            or now - self.last_fired.get((side, label), -10) < 2
        ):
            return
        self.sent.add(side)
        self.last_fired[side, label] = now
        self.publish(
            "avatar.cue",
            target={"target_kind": side, "target_id": target},
            seq=1,
            expires=expires,
            **ACTIONS[label],
        )

    def cancel(self, side):
        if target := self.current.pop(side, None):
            self.sent.discard(side)
            self.publish("avatar.cancel", target={"target_kind": side, "target_id": target}, seq=2)
