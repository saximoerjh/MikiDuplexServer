"""Only the current desktop's microphone may enter the SDK audio pipeline."""

from livekit import rtc
from livekit.agents.voice import io


def restrict(local, identity: str | None):
    rules = (
        [rtc.ParticipantTrackPermission(participant_identity=identity, allow_all=True)]
        if identity
        else []
    )
    local.set_track_subscription_permissions(
        allow_all_participants=False, participant_permissions=rules
    )


class Microphone(io.AudioInput):
    def __init__(self, track, stamp, source):
        super().__init__(label="Miki microphone")
        self.stamp = stamp
        self.current = source
        self.stream = rtc.AudioStream(
            track, sample_rate=16000, num_channels=1, frame_size_ms=20, capacity=20
        )

    async def __anext__(self):
        while True:
            frame = (await self.stream.__anext__()).frame
            if self.stamp == self.current():
                frame.userdata["miki_source"] = self.stamp
                return frame

    async def close(self):
        await self.stream.aclose()
