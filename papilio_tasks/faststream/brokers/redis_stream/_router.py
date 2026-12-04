from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, Literal, ParamSpec, TypedDict, TypeVar, overload

from ._event import Payload, RedisStreamEvent
from ._native import AckPolicy, NativeRouter, RedisBroker, StreamSub

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
_Handler = TypeVar("_Handler", bound=Callable[..., object])


class SubscriberOptions(TypedDict, total=False):
    ack_policy: AckPolicy


@dataclass(frozen=True, slots=True)
class Subscription:
    target: StreamSub[bool]
    max_workers: int | None
    handler: Callable[..., object]
    ack_policy: AckPolicy | None

    def register(self, broker: NativeRouter | RedisBroker) -> None:
        options: SubscriberOptions = {}
        if self.ack_policy is not None:
            options["ack_policy"] = self.ack_policy
        subscriber = broker.subscriber(
            stream=self.target, max_workers=self.max_workers, **options
        )
        subscriber(self.handler)


class RedisStreamRouter:
    def __init__(
        self, *, group: str | None = None, consumer: str | None = None
    ) -> None:
        self._subscriptions: list[Subscription] = []
        if bool(group) != bool(consumer):
            raise ValueError("A Redis stream group requires a group and consumer name.")
        self._group = group
        self._consumer = consumer

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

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
    ) -> Callable[[_Handler], _Handler]:
        target = subscription
        if target is None:
            target = StreamSub(event.stream, group=self._group, consumer=self._consumer)
        if target.name != event.stream:
            raise ValueError(f"The subscriber must use Redis stream {event.stream!r}.")

        def decorate(handler: _Handler) -> _Handler:
            declaration = Subscription(target, max_workers, handler, ack_policy)
            self._subscriptions.append(declaration)
            return handler

        return decorate
