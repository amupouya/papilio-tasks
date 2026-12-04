from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Concatenate, ParamSpec, TypeVar

from ..._events import Event
from ._app import RedisApplication
from ._event import Payload, event_headers
from ._native import PubSub, RedisBroker
from ._router import FeatureRouter, Registrar

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class RedisPubSubEvent(Event[Payload]):
    channel: str = field(kw_only=True)

    def __post_init__(self) -> None:
        if (
            not self.name
            or not self.channel
            or any(character in self.channel for character in "*{}")
        ):
            raise ValueError(
                "A Redis Pub/Sub event requires a name and a concrete channel."
            )

    def outbox_headers(self) -> dict[str, str]:
        raise ValueError("The outbox requires a Redis list or stream.")


class RedisPubSubRouter(FeatureRouter):
    def subscriber(
        self,
        event: RedisPubSubEvent[Payload],
        /,
        *,
        subscription: PubSub | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]:
        target = PubSub(event.channel) if subscription is None else subscription
        if target.name != event.channel or target.pattern:
            raise ValueError(
                f"The subscriber must use concrete Redis channel {event.channel!r}."
            )

        def register(broker: Registrar, handler: Callable[..., object]) -> None:
            subscriber = broker.subscriber(target, max_workers=max_workers)
            subscriber(handler)

        return self._subscriber(event.channel, register)


class RedisPubSubProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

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
        message_headers = event_headers(event.name, headers)
        return await self._broker.publish(
            payload,
            channel=event.channel,
            headers=message_headers,
            correlation_id=correlation_id,
        )


class RedisPubSubApp(RedisApplication[RedisPubSubRouter, RedisPubSubProducer]):
    def __init__(
        self, url: str, *, broker_factory: Callable[[str], RedisBroker] = RedisBroker
    ) -> None:
        super().__init__(url, broker_factory, RedisPubSubProducer)
