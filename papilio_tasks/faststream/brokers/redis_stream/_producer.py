from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import (
    DESTINATION_HEADER,
    DESTINATION_TYPE_HEADER,
    Payload,
    RedisStreamEvent,
)
from ._native import RedisBroker


class RedisStreamProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def send(
        self, event: RedisStreamEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: RedisStreamEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: Mapping[str, object] | None = None,
        correlation_id: str | None = None,
        maxlen: int | None = None,
    ) -> bytes:
        """Append an event and return the Redis stream entry ID."""
        message_headers = dict(headers) if headers is not None else {}
        message_headers["event_type"] = event.name
        return await self._broker.publish(
            payload,
            stream=event.stream,
            headers=message_headers,
            correlation_id=correlation_id,
            maxlen=maxlen,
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
        if (
            headers.get(TRANSPORT_HEADER) != "redis"
            or headers.get(DESTINATION_TYPE_HEADER) != "stream"
        ):
            raise ValueError("This outbox queue requires Redis stream events.")
        destination = headers[DESTINATION_HEADER]
        message_headers: dict[str, object] = {
            "content-type": content_type,
            "event_id": headers["correlation_id"],
            "event_type": headers[EVENT_NAME_HEADER],
        }
        entry = await self._broker.publish(
            payload,
            stream=destination,
            headers=message_headers,
            correlation_id=correlation_id,
        )
        if not entry:
            raise RuntimeError(
                f"Redis did not confirm the append to stream {destination!r}."
            )
