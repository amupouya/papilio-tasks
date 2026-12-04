from dataclasses import dataclass, field
from typing import TypeVar

from ..._events import Event
from ._native import SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)


@dataclass(frozen=True, slots=True)
class RedisPubSubEvent(Event[Payload]):
    channel: str = field(kw_only=True)

    def __post_init__(self) -> None:
        if (
            not self.name
            or not self.channel
            or any(character in self.channel for character in "*{}")
        ):
            raise ValueError(
                "A Redis Pub/Sub event requires a name and a concrete channel."
            )

    def outbox_headers(self) -> dict[str, str]:
        raise ValueError("The outbox requires a Redis list or stream.")
