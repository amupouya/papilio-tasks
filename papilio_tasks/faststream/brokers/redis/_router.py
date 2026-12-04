from collections.abc import Callable
from dataclasses import dataclass
from typing import TypedDict, TypeVar

from ._native import AckPolicy, NativeRouter, RedisBroker

Handler = TypeVar("Handler", bound=Callable[..., object])
Registrar = NativeRouter | RedisBroker
SubscriptionKey = str | tuple[str, str] | int
Register = Callable[[Registrar, Callable[..., object]], None]


class SubscriberOptions(TypedDict, total=False):
    ack_policy: AckPolicy


@dataclass(frozen=True, slots=True)
class Subscription:
    destination: str
    key: str | tuple[str, str] | None
    handler: Callable[..., object]
    attach: Register

    def register(self, broker: Registrar) -> None:
        self.attach(broker, self.handler)


class FeatureRouter:
    def __init__(self) -> None:
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

    def _subscriber(
        self,
        destination: str,
        attach: Register,
        *,
        key: str | tuple[str, str] | None = None,
    ) -> Callable[[Handler], Handler]:
        def decorate(handler: Handler) -> Handler:
            subscription = Subscription(destination, key, handler, attach)
            self._subscriptions.append(subscription)
            return handler

        return decorate
