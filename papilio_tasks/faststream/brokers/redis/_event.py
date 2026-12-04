from dataclasses import dataclass
from typing import Literal, TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)
Destination = Literal["channel", "list", "stream"]
DESTINATION_HEADER = "papilio-redis-destination"
DESTINATION_TYPE_HEADER = "papilio-redis-destination-type"


@dataclass(frozen=True, slots=True, init=False)
class RedisEvent(Event[Payload]):
    """Associate a payload with one Redis channel, list or stream."""

    destination: str
    destination_type: Destination

    def __init__(
        self,
        model: type[Payload],
        *,
        name: str,
        channel: str | None = None,
        list: str | None = None,
        stream: str | None = None,
    ) -> None:
        candidates: tuple[tuple[Destination, str | None], ...] = (
            ("channel", channel),
            ("list", list),
            ("stream", stream),
        )
        selected = [(kind, value) for kind, value in candidates if value is not None]
        if not name or len(selected) != 1:
            raise ValueError("An event requires a name and one Redis destination.")
        kind, destination = selected[0]
        if not destination:
            raise ValueError("A Redis destination requires a nonempty name.")
        if kind == "channel" and any(character in destination for character in "*{}"):
            raise ValueError("An event requires a concrete Redis Pub/Sub channel.")
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "destination", destination)
        object.__setattr__(self, "destination_type", kind)

    def outbox_headers(self) -> dict[str, str]:
        if self.destination_type == "channel":
            raise ValueError("The outbox requires a Redis list or stream.")
        return {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "redis",
            DESTINATION_HEADER: self.destination,
            DESTINATION_TYPE_HEADER: self.destination_type,
        }
