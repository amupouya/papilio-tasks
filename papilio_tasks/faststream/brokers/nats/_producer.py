from collections.abc import Mapping

from ..._events import EVENT_NAME_HEADER, TRANSPORT_HEADER
from ..._message import RESULT_HEADER, ResultMessage
from ._event import STREAM_HEADER, SUBJECT_HEADER, NatsEvent, Payload
from ._native import NatsBroker, PubAck


class NatsProducer:
    """Publish typed events through one connected NATS broker."""

    def __init__(self, broker: NatsBroker) -> None:
        self._broker = broker

    async def send(
        self, event: NatsEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: NatsEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: dict[str, str] | None = None,
        correlation_id: str | None = None,
        timeout: float | None = None,
    ) -> PubAck | None:
        stream = event.stream.name if event.stream is not None else None
        return await self._broker.publish(
            payload,
            subject=event.subject,
            stream=stream,
            headers=headers,
            correlation_id=correlation_id,
            timeout=timeout,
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
        """Forward stored bytes and require the expected JetStream acknowledgement."""
        if headers.get(TRANSPORT_HEADER) != "nats":
            raise ValueError(
                "This outbox queue contains an event for another transport."
            )
        event_id = headers["correlation_id"]
        stream = headers[STREAM_HEADER]
        message_headers = {
            "content-type": content_type or "",
            "event_id": event_id,
            "event_type": headers[EVENT_NAME_HEADER],
            "Nats-Msg-Id": event_id,
        }
        ack = await self._broker.publish(
            payload,
            subject=headers[SUBJECT_HEADER],
            stream=stream,
            headers=message_headers,
            correlation_id=correlation_id,
        )
        if ack.stream != stream or ack.seq < 1:
            raise RuntimeError(f"JetStream did not confirm outbox event {event_id!r}.")
