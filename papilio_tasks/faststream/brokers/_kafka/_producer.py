from collections.abc import Callable, Mapping
from typing import Generic, Protocol, TypeVar

from faststream.types import SendableMessage

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ._event import KEY_HEADER, TOPIC_HEADER, KafkaPayload, NativeTopic, TopicEvent

Result = TypeVar("Result")
Result_co = TypeVar("Result_co", covariant=True)


class Publisher(Protocol[Result_co]):
    async def __call__(
        self,
        message: SendableMessage,
        topic: str,
        /,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        headers: Mapping[str, str | bytes | None] | None = None,
        correlation_id: str | None = None,
        no_confirm: bool = False,
    ) -> Result_co: ...


class TopicProducer(Generic[NativeTopic, Result]):
    """Publish typed events using the selected driver's native result and errors."""

    def __init__(
        self,
        publish: Publisher[Result],
        confirmed: Callable[[Result], bool],
    ) -> None:
        self._publish = publish
        self._confirmed = confirmed

    async def publish(
        self,
        event: TopicEvent[KafkaPayload, NativeTopic],
        payload: KafkaPayload,
        /,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        headers: Mapping[str, str | bytes | None] | None = None,
        correlation_id: str | None = None,
        no_confirm: bool = False,
    ) -> Result:
        message_headers: dict[str, str | bytes | None] = (
            dict(headers) if headers is not None else {}
        )
        message_headers["event_type"] = event.name
        return await self._publish(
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
        confirmation = await self._publish(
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
        if not self._confirmed(confirmation):
            raise RuntimeError(f"Kafka did not confirm outbox event {event_id!r}.")
