from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ._event import (
    DESTINATION_HEADER,
    DESTINATION_TYPE_HEADER,
    Destination,
    Payload,
    RedisEvent,
)
from ._native import RedisBroker, SendableMessage


class RedisProducer:
    """Publish typed events through one connected Redis broker."""

    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def publish(
        self,
        event: RedisEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: Mapping[str, object] | None = None,
        correlation_id: str | None = None,
        maxlen: int | None = None,
    ) -> int | bytes:
        """Return the native subscriber count, list length or stream entry ID."""
        message_headers = dict(headers) if headers is not None else {}
        message_headers["event_type"] = event.name
        return await self._publish(
            payload,
            destination=event.destination,
            kind=event.destination_type,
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
        """Forward stored bytes and require acceptance by a Redis list or stream."""
        if headers.get(TRANSPORT_HEADER) != "redis":
            raise ValueError(
                "This outbox queue contains an event for another transport."
            )
        kind = headers[DESTINATION_TYPE_HEADER]
        if kind != "stream" and kind != "list":
            raise ValueError("The outbox requires a Redis list or stream.")
        event_id = headers["correlation_id"]
        message_headers: dict[str, object] = {
            "content-type": content_type,
            "event_id": event_id,
            "event_type": headers[EVENT_NAME_HEADER],
        }
        result = await self._publish(
            payload,
            destination=headers[DESTINATION_HEADER],
            kind=kind,
            headers=message_headers,
            correlation_id=correlation_id,
        )
        confirmed = (
            isinstance(result, bytes) and bool(result)
            if kind == "stream"
            else (isinstance(result, int) and result > 0)
        )
        if not confirmed:
            raise RuntimeError(f"Redis did not confirm outbox event {event_id!r}.")

    async def _publish(
        self,
        payload: SendableMessage,
        *,
        destination: str,
        kind: Destination,
        headers: dict[str, object] | None,
        correlation_id: str | None,
        maxlen: int | None = None,
    ) -> int | bytes:
        if kind == "stream":
            return await self._broker.publish(
                payload,
                stream=destination,
                headers=headers,
                correlation_id=correlation_id,
                maxlen=maxlen,
            )
        if maxlen is not None:
            raise ValueError("Only Redis streams accept maxlen.")
        return await self._broker.publish(
            payload,
            channel=destination if kind == "channel" else None,
            list=destination if kind == "list" else None,
            headers=headers,
            correlation_id=correlation_id,
        )
