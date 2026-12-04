from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, ParamSpec, TypeVar

from ._event import Payload, RedisPubSubEvent
from ._native import NativeRouter, PubSub, RedisBroker

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class Subscription:
    target: PubSub
    max_workers: int | None
    handler: Callable[..., object]

    def register(self, broker: NativeRouter | RedisBroker) -> None:
        subscriber = broker.subscriber(
            channel=self.target, max_workers=self.max_workers
        )
        subscriber(self.handler)


class RedisPubSubRouter:
    def __init__(self) -> None:
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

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

        def decorate(
            handler: Callable[Concatenate[Payload, _Parameters], _Result],
        ) -> Callable[Concatenate[Payload, _Parameters], _Result]:
            declaration = Subscription(target, max_workers, handler)
            self._subscriptions.append(declaration)
            return handler

        return decorate
