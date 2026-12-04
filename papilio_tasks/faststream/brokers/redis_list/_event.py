from dataclasses import dataclass, field
from typing import TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)
DESTINATION_HEADER = "papilio-redis-destination"
DESTINATION_TYPE_HEADER = "papilio-redis-destination-type"


@dataclass(frozen=True, slots=True)
class RedisListEvent(Event[Payload]):
    list: str = field(kw_only=True)

    def __post_init__(self) -> None:
        if not self.name or not self.list:
            raise ValueError("A Redis list event requires a name and a list.")

    def outbox_headers(self) -> dict[str, str]:
        return {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "redis",
            DESTINATION_HEADER: self.list,
            DESTINATION_TYPE_HEADER: "list",
        }
