from dataclasses import dataclass
from typing import TypeVar

from faststream.types import SendableMessage

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import Topic

TOPIC_HEADER = "papilio-kafka-topic"
KEY_HEADER = "papilio-kafka-key"
KafkaPayload = TypeVar("KafkaPayload", bound=SendableMessage)


@dataclass(frozen=True, slots=True, init=False)
class KafkaEvent(Event[KafkaPayload]):
    """Associate a payload type with a Kafka topic and optional default key."""

    topic: Topic
    key: bytes | None

    def __init__(
        self,
        model: type[KafkaPayload],
        *,
        name: str,
        topic: Topic | str,
        key: bytes | None = None,
    ) -> None:
        resolved = Topic(topic) if isinstance(topic, str) else topic
        if not name or not resolved.name:
            raise ValueError("An event requires a name and a Kafka topic.")
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "topic", resolved)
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
