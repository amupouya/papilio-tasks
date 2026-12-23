from collections.abc import Mapping

from ..._message import RESULT_HEADER, ResultMessage
from ._event import Payload, RedisPubSubEvent
from ._native import RedisBroker


class RedisPubSubProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def send(
        self, event: RedisPubSubEvent[Payload], payload: Payload, /
    ) -> ResultMessage:
        """Request a result from one logical subscriber."""
        message = ResultMessage()
        await self.publish(event, payload, headers={RESULT_HEADER: message.id})
        return message

    async def publish(
        self,
        event: RedisPubSubEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: Mapping[str, object] | None = None,
        correlation_id: str | None = None,
    ) -> int:
        """Publish an event and return the number of subscribed clients."""
        message_headers = dict(headers) if headers is not None else {}
        message_headers["event_type"] = event.name
        return await self._broker.publish(
            payload,
            channel=event.channel,
            headers=message_headers,
            correlation_id=correlation_id,
        )
