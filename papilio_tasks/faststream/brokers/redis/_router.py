from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, Literal, ParamSpec, TypedDict, TypeVar, overload

from ._event import Payload, RedisEvent
from ._native import AckPolicy, ListSub, PubSub, RedisBroker, StreamSub

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
_Handler = TypeVar("_Handler", bound=Callable[..., object])
NativeSubscription = PubSub | ListSub[bool] | StreamSub[bool]
SubscriptionKey = tuple[str, str, str | int]


class SubscriberOptions(TypedDict, total=False):
    ack_policy: AckPolicy


@dataclass(frozen=True, slots=True)
class Subscription:
    destination: NativeSubscription
    ack_policy: AckPolicy | None
    max_workers: int | None
    handler: Callable[..., object]

    @property
    def key(self) -> SubscriptionKey:
        target = self.destination
        if isinstance(target, ListSub):
            return ("list", target.name, "")
        if isinstance(target, StreamSub) and target.group:
            return ("stream", target.name, target.group)
        return ("subscriber", target.name, id(self))

    def register(self, broker: RedisBroker) -> None:
        target = self.destination
        options: SubscriberOptions = {}
        if self.ack_policy is not None:
            options["ack_policy"] = self.ack_policy
        subscriber = broker.subscriber(
            target if isinstance(target, PubSub) else None,
            list=target if isinstance(target, ListSub) else None,
            stream=target if isinstance(target, StreamSub) else None,
            max_workers=self.max_workers,
            **options,
        )
        subscriber(self.handler)


class RedisRouter:
    """Collect a feature's Redis subscriptions and optional stream group defaults."""

    def __init__(
        self,
        *,
        group: str | None = None,
        consumer: str | None = None,
    ) -> None:
        if bool(group) != bool(consumer):
            raise ValueError("A Redis stream group requires a group and consumer name.")
        self._group = group
        self._consumer = consumer
        self._declarations: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._declarations)

    @overload
    def subscriber(
        self,
        event: RedisEvent[Payload],
        /,
        *,
        subscription: PubSub
        | ListSub[Literal[False]]
        | StreamSub[Literal[False]]
        | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]: ...

    @overload
    def subscriber(
        self,
        event: RedisEvent[Payload],
        /,
        *,
        subscription: ListSub[Literal[True]] | StreamSub[Literal[True]],
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[list[Payload], _Parameters], _Result]],
        Callable[Concatenate[list[Payload], _Parameters], _Result],
    ]: ...

    def subscriber(
        self,
        event: RedisEvent[Payload],
        /,
        *,
        subscription: NativeSubscription | None = None,
        ack_policy: AckPolicy | None = None,
        max_workers: int | None = None,
    ) -> Callable[[_Handler], _Handler]:
        """Register a typed handler while preserving its original signature."""
        target = self._resolve_subscription(event, subscription)

        def decorate(handler: _Handler) -> _Handler:
            declaration = Subscription(target, ack_policy, max_workers, handler)
            self._declarations.append(declaration)
            return handler

        return decorate

    def _resolve_subscription(
        self, event: RedisEvent[Payload], subscription: NativeSubscription | None
    ) -> NativeSubscription:
        name = event.destination
        kind = event.destination_type
        if subscription is None:
            if kind == "channel":
                return PubSub(name)
            if kind == "list":
                return ListSub(name)
            return StreamSub(name, group=self._group, consumer=self._consumer)

        if isinstance(subscription, PubSub):
            if subscription.pattern:
                raise ValueError(
                    "A typed event requires a concrete Redis subscription channel."
                )
            selected_kind = "channel"
        elif isinstance(subscription, ListSub):
            selected_kind = "list"
        else:
            selected_kind = "stream"
        if selected_kind != kind or subscription.name != name:
            raise ValueError(
                f"The Redis subscription must match the event's {kind} {name!r}."
            )
        return subscription
