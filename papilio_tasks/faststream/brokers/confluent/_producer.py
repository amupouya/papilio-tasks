from asyncio import Future
from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import KEY_HEADER, TOPIC_HEADER, KafkaEvent, KafkaPayload
from ._native import KafkaBroker, Message

PublishResult = Message | None | Future[Message | None]


def _confirmed(result: PublishResult) -> bool:
    if not isinstance(result, Message) or result.error() is not None:
        return False
    offset = result.offset()
    return offset is not None and offset >= 0


class KafkaProducer:
    """Publish typed events using the selected driver's native result and errors."""

    def __init__(self, broker: KafkaBroker) -> None:
        self._broker = broker

    async def send(
        self, event: KafkaEvent[KafkaPayload], payload: KafkaPayload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: KafkaEvent[KafkaPayload],
        payload: KafkaPayload,
        /,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        headers: Mapping[str, str | bytes | None] | None = None,
        correlation_id: str | None = None,
        no_confirm: bool = False,
    ) -> PublishResult:
        message_headers: dict[str, str | bytes | None] = (
            dict(headers) if headers is not None else {}
        )
        message_headers["event_type"] = event.name
        return await self._broker.publish(
            payload,
            event.topic.name,
            key=event.key if key is None else key,
            partition=partition,
            headers=message_headers,
            correlation_id=correlation_id,
            no_confirm=no_confirm,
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
        """Forward stored bytes and require acceptance before the relay can ack."""
        if headers.get(TRANSPORT_HEADER) != "kafka":
            raise ValueError(
                "This outbox queue contains an event for another transport."
            )
        event_id = headers["correlation_id"]
        key = headers.get(KEY_HEADER)
        confirmation = await self._broker.publish(
            payload,
            headers[TOPIC_HEADER],
            key=bytes.fromhex(key) if key is not None else None,
            headers={
                "event_id": event_id,
                "event_type": headers[EVENT_NAME_HEADER],
                "content-type": content_type,
            },
            correlation_id=correlation_id,
            no_confirm=False,
        )
        if not _confirmed(confirmation):
            raise RuntimeError(f"Kafka did not confirm outbox event {event_id!r}.")
