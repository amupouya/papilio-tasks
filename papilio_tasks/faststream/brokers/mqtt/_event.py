from dataclasses import dataclass
from typing import TypeVar

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER, Event
from ._native import QoS, SendableMessage

Payload = TypeVar("Payload", bound=SendableMessage)
TOPIC_HEADER = "papilio-mqtt-topic"
RETAIN_HEADER = "papilio-mqtt-retain"


@dataclass(frozen=True, slots=True, init=False)
class MQTTEvent(Event[Payload]):
    """Associate a typed payload with its concrete MQTT publication topic."""

    topic: str
    qos: QoS
    retain: bool

    def __init__(
        self,
        model: type[Payload],
        *,
        name: str,
        topic: str,
        qos: QoS = QoS.AT_MOST_ONCE,
        retain: bool = False,
    ) -> None:
        if not name or not topic or any(character in topic for character in "+#\0"):
            raise ValueError("An event requires a name and a concrete MQTT topic.")
        object.__setattr__(self, "model", model)
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "topic", topic)
        object.__setattr__(self, "qos", qos)
        object.__setattr__(self, "retain", retain)

    def outbox_headers(self) -> dict[str, str]:
        if self.qos != QoS.AT_LEAST_ONCE:
            raise ValueError("The MQTT outbox requires QoS 1 events.")
        return {
            EVENT_NAME_HEADER: self.name,
            TRANSPORT_HEADER: "mqtt",
            TOPIC_HEADER: self.topic,
            RETAIN_HEADER: "true" if self.retain else "false",
        }
