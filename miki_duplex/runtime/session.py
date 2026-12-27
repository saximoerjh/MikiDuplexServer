from livekit.agents import llm


class SessionStore:
    """One committed boundary in memory. A server playback end is not a client ACK."""

    def __init__(self):
        self.clear()

    def clear(self):
        self.boundary = None
        self._data = None

    def save(self, history: llm.ChatContext, utterance_id: str, state: str):
        self._data = history.to_dict(
            exclude_function_call=True, exclude_metrics=True, exclude_config_update=True
        )
        self.boundary = (utterance_id, state)

    def read(self):
        return llm.ChatContext.from_dict(self._data) if self._data is not None else None
