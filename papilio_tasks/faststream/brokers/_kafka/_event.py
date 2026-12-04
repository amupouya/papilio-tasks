from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

from faststream.types import SendableMessage

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event

TOPIC_HEADER = "papilio-kafka-topic"
KEY_HEADER = "papilio-kafka-key"
KafkaPayload = TypeVar("KafkaPayload", bound=SendableMessage)


class NamedTopic(Protocol):
    @property
    def name(self) -> str: ...


NativeTopic = TypeVar("NativeTopic", bound=NamedTopic)


@dataclass(frozen=True, slots=True, init=False)
class TopicEvent(Event[KafkaPayload], Generic[KafkaPayload, NativeTopic]):
    """Associate a typed payload with a driver-specific Kafka topic."""

    topic: NativeTopic
    key: bytes | None

    def __init__(
        self,
        model: type[KafkaPayload],
        *,
        name: str,
        topic: NativeTopic,
        key: bytes | None,
    ) -> None:
        if not name or not topic.name:
            raise ValueError("An event requires a name and a Kafka topic.")
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "topic", topic)
        object.__setattr__(self, "key", key)

    def outbox_headers(self) -> dict[str, str]:
        headers = {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "kafka",
            TOPIC_HEADER: self.topic.name,
        }
        if self.key is not None:
            headers[KEY_HEADER] = self.key.hex()
        return headers
