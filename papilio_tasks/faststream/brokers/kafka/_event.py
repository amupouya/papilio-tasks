from .._kafka._event import KafkaPayload, TopicEvent
from ._native import Topic


class KafkaEvent(TopicEvent[KafkaPayload, Topic]):
    """Associate a typed payload with a Kafka topic and optional default key."""

    __slots__ = ()

    def __init__(
        self,
        model: type[KafkaPayload],
        *,
        name: str,
        topic: Topic | str,
        key: bytes | None = None,
    ) -> None:
        resolved = Topic(topic) if isinstance(topic, str) else topic
        super().__init__(model, name=name, topic=resolved, key=key)
