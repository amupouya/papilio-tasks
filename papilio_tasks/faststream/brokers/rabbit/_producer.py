from collections.abc import Mapping

from aio_pika.abc import HeadersType
from aiormq.abc import ConfirmationFrameType
from pamqp.commands import Basic

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import EXCHANGE_HEADER, ROUTING_KEY_HEADER, Payload, RabbitEvent
from ._native import RabbitBroker


class RabbitProducer:
    """Publish typed events through a broker owned by an application scope."""

    def __init__(self, broker: RabbitBroker) -> None:
        self._broker = broker

    async def send(
        self, event: RabbitEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: RabbitEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: HeadersType | None = None,
        message_id: str | None = None,
        correlation_id: str | None = None,
        persist: bool = True,
        timeout: float | None = None,
    ) -> ConfirmationFrameType | None:
        return await self._broker.publish(
            payload,
            exchange=event.exchange,
            routing_key=event.routing_key,
            headers=headers,
            message_id=message_id,
            correlation_id=correlation_id,
            message_type=event.name,
            persist=persist,
            timeout=timeout,
        )

    async def publish_encoded(
        self,
        payload: bytes,
        /,
        *,
        exchange: str,
        routing_key: str,
        event_id: str,
        event_name: str,
        content_type: str | None,
        correlation_id: str | None,
    ) -> None:
        """Forward stored bytes and require acceptance before the relay can ack."""
        confirmation = await self._broker.publish(
            payload,
            exchange=exchange,
            routing_key=routing_key,
            mandatory=True,
            persist=True,
            message_id=event_id,
            message_type=event_name,
            content_type=content_type,
            correlation_id=correlation_id,
            headers={"event_id": event_id},
        )
        if isinstance(confirmation, Basic.Ack):
            return
        raise RuntimeError(f"RabbitMQ did not confirm outbox event {event_id!r}.")

    async def publish_stored(
        self,
        payload: bytes,
        /,
        *,
        headers: Mapping[str, str],
        content_type: str | None,
        correlation_id: str | None,
    ) -> None:
        """Forward a stored RabbitMQ event, including rows written before transport tags."""
        if headers.get(TRANSPORT_HEADER, "rabbit") != "rabbit":
            raise ValueError(
                "This outbox queue contains an event for another transport."
            )
        await self.publish_encoded(
            payload,
            exchange=headers[EXCHANGE_HEADER],
            routing_key=headers[ROUTING_KEY_HEADER],
            event_id=headers["correlation_id"],
            event_name=headers[EVENT_NAME_HEADER],
            content_type=content_type,
            correlation_id=correlation_id,
        )
