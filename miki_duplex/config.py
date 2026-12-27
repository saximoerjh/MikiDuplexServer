import os
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator


def required(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Set {name}")
    return value


def agent_name():
    return os.getenv("MIKI_AGENT_NAME", "miki-duplex").strip() or "miki-duplex"


Name = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")]


class Aliases(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")
    asr: Name = "ears"
    llm: Name = "chat"
    tts: Name = "voice"

    @model_validator(mode="after")
    def distinct(self):
        if len({self.asr, self.llm, self.tts}) != 3:
            raise ValueError("each model needs a separate alias")
        return self
