from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Concatenate, Literal, ParamSpec, TypeVar, overload

from ..._events import Event
from ._app import RedisApplication
from ._event import Payload, event_headers, outbox_headers, stored_message
from ._native import AckPolicy, RedisBroker, StreamSub
from ._router import FeatureRouter, Handler, Registrar, SubscriberOptions

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class RedisStreamEvent(Event[Payload]):
    stream: str = field(kw_only=True)

    def __post_init__(self) -> None:
        if not self.name or not self.stream:
            raise ValueError("A Redis stream event requires a name and a stream.")

    def outbox_headers(self) -> dict[str, str]:
        return outbox_headers(self.name, self.stream, "stream")


class RedisStreamRouter(FeatureRouter):
    def __init__(
        self, *, group: str | None = None, consumer: str | None = None
    ) -> None:
        super().__init__()
        if bool(group) != bool(consumer):
            raise ValueError("A Redis stream group requires a group and consumer name.")
        self._group = group
        self._consumer = consumer

    @overload
    def subscriber(
        self,
        event: RedisStreamEvent[Payload],
        /,
        *,
        subscription: StreamSub[Literal[False]] | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]: ...

    @overload
    def subscriber(
        self,
        event: RedisStreamEvent[Payload],
        /,
        *,
        subscription: StreamSub[Literal[True]],
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[list[Payload], _Parameters], _Result]],
        Callable[Concatenate[list[Payload], _Parameters], _Result],
    ]: ...

    def subscriber(
        self,
        event: RedisStreamEvent[Payload],
        /,
        *,
        subscription: StreamSub[bool] | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[[Handler], Handler]:
        target = subscription
        if target is None:
            target = StreamSub(event.stream, group=self._group, consumer=self._consumer)
        if target.name != event.stream:
            raise ValueError(f"The subscriber must use Redis stream {event.stream!r}.")
        options: SubscriberOptions = {}
        if ack_policy is not None:
            options["ack_policy"] = ack_policy
        key = (event.stream, target.group) if target.group else None

        def register(broker: Registrar, handler: Callable[..., object]) -> None:
            subscriber = broker.subscriber(
                stream=target, max_workers=max_workers, **options
            )
            subscriber(handler)

        return self._subscriber(event.stream, register, key=key)


class RedisStreamProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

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
        message_headers = event_headers(event.name, headers)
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
        destination, message_headers = stored_message(headers, content_type, "stream")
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


class RedisStreamApp(RedisApplication[RedisStreamRouter, RedisStreamProducer]):
    def __init__(
        self, url: str, *, broker_factory: Callable[[str], RedisBroker] = RedisBroker
    ) -> None:
        super().__init__(url, broker_factory, RedisStreamProducer)
