from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import DESTINATION_HEADER, DESTINATION_TYPE_HEADER, Payload, RedisListEvent
from ._native import RedisBroker


class RedisListProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def send(
        self, event: RedisListEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: RedisListEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: Mapping[str, object] | None = None,
        correlation_id: str | None = None,
    ) -> int:
        """Append an event and return the new list length."""
        message_headers = dict(headers) if headers is not None else {}
        message_headers["event_type"] = event.name
        return await self._broker.publish(
            payload,
            list=event.list,
            headers=message_headers,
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
        if (
            headers.get(TRANSPORT_HEADER) != "redis"
            or headers.get(DESTINATION_TYPE_HEADER) != "list"
        ):
            raise ValueError("This outbox queue requires Redis list events.")
        destination = headers[DESTINATION_HEADER]
        message_headers: dict[str, object] = {
            "content-type": content_type,
            "event_id": headers["correlation_id"],
            "event_type": headers[EVENT_NAME_HEADER],
        }
        length = await self._broker.publish(
            payload,
            list=destination,
            headers=message_headers,
            correlation_id=correlation_id,
        )
        if length < 1:
            raise RuntimeError(
                f"Redis did not confirm the append to list {destination!r}."
            )
