from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import RETAIN_HEADER, TOPIC_HEADER, MQTTEvent, Payload
from ._native import MQTTBroker, MQTTClient, PublishProperties, QoS


class MQTTProducer:
    """Publish typed events through one connected MQTT broker."""

    def __init__(self, broker: MQTTBroker, client: MQTTClient) -> None:
        self._broker = broker
        self._client = client

    async def send(
        self, event: MQTTEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: MQTTEvent[Payload],
        payload: Payload,
        /,
        *,
        qos: QoS | None = None,
        retain: bool | None = None,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
    ) -> None:
        await self._broker.publish(
            payload,
            topic=event.topic,
            qos=event.qos if qos is None else qos,
            retain=event.retain if retain is None else retain,
            headers=headers,
            correlation_id=correlation_id,
        )

    async def publish_stored(
        self,
        payload: bytes,
        /,
        *,
        headers: Mapping[str, str],
        content_type: str | None,
        correlation_id: str | None,
    ) -> None:
        """Send stored bytes with MQTT 5 properties and await a successful PUBACK."""
        if headers.get(TRANSPORT_HEADER) != "mqtt":
            raise ValueError(
                "This outbox queue contains an event for another transport."
            )
        event_id = headers["correlation_id"]
        correlation_data = (correlation_id or event_id).encode()
        # FastStream's typed publish encodes bytes without an MQTT Content Type.
        # Use the same connected client to send the stored properties and body.
        properties = PublishProperties(
            content_type=content_type,
            correlation_data=correlation_data,
            user_properties=(
                ("event_id", event_id),
                ("event_type", headers[EVENT_NAME_HEADER]),
            ),
        )
        await self._client.publish(
            headers[TOPIC_HEADER],
            payload,
            qos=QoS.AT_LEAST_ONCE,
            retain=headers[RETAIN_HEADER] == "true",
            properties=properties,
        )
