from dataclasses import dataclass
from typing import TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import JStream, SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)
SUBJECT_HEADER = "papilio-nats-subject"
STREAM_HEADER = "papilio-nats-stream"


@dataclass(frozen=True, slots=True, init=False)
class NatsEvent(Event[Payload]):
    """Associate a payload with a concrete subject and optional JetStream stream."""

    subject: str
    stream: JStream | None

    def __init__(
        self,
        model: type[Payload],
        *,
        name: str,
        subject: str,
        stream: JStream | str | None = None,
    ) -> None:
        parts = subject.split(".")
        if (
            not name
            or not all(parts)
            or any(character.isspace() or character in "*>{}" for character in subject)
        ):
            raise ValueError("An event requires a name and a concrete NATS subject.")
        resolved = JStream(stream) if isinstance(stream, str) else stream
        if resolved is not None and not resolved.name:
            raise ValueError("An event requires a named JetStream stream.")
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "subject", subject)
        object.__setattr__(self, "stream", resolved)

    def outbox_headers(self) -> dict[str, str]:
        if self.stream is None:
            raise ValueError("The outbox requires a JetStream stream for NATS events.")
        return {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "nats",
            SUBJECT_HEADER: self.subject,
            STREAM_HEADER: self.stream.name,
        }
