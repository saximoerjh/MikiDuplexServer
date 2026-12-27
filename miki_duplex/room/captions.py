from livekit.agents.voice import io
from livekit.agents.voice.transcription import TranscriptSynchronizer

from .events import RoomEvents


class Captions(io.TextOutput):
    def __init__(self, events: RoomEvents, valid):
        super().__init__(label="Miki directed captions", next_in_chain=None)
        self.events = events
        self.valid = valid
        self.uid = None

    async def capture_text(self, text: str):
        if self.valid():
            self.uid = self.uid or self.events.speech_id
            self.events.spoken_text(self.uid, text)

    def flush(self):
        self.uid = None


def synchronize(session, events, valid):
    sync = TranscriptSynchronizer(
        next_in_chain_audio=session.output.audio, next_in_chain_text=Captions(events, valid)
    )
    session.output.audio = sync.audio_output
    session.output.transcription = sync.text_output
    return sync
