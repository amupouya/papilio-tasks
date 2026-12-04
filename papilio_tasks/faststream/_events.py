from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Generic, TypeVar

Payload = TypeVar("Payload")
EVENT_NAME_HEADER = "papilio-event-name"
TRANSPORT_HEADER = "papilio-transport"


@dataclass(frozen=True, slots=True)
class Event(ABC, Generic[Payload]):
    """Associate a typed payload with an event name and transport destination."""

    model: type[Payload]
    name: str

    @abstractmethod
    def outbox_headers(self) -> dict[str, str]:
        """Encode the destination for storage independently of a live broker."""
