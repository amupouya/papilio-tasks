from collections.abc import Callable
from dataclasses import dataclass
from typing import Concatenate, Literal, ParamSpec, TypeVar, overload

from ._event import Payload, RedisListEvent
from ._native import ListSub, NativeRouter, RedisBroker

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
_Handler = TypeVar("_Handler", bound=Callable[..., object])


@dataclass(frozen=True, slots=True)
class Subscription:
    target: ListSub[bool]
    max_workers: int | None
    handler: Callable[..., object]

    def register(self, broker: NativeRouter | RedisBroker) -> None:
        subscriber = broker.subscriber(list=self.target, max_workers=self.max_workers)
        subscriber(self.handler)


class RedisListRouter:
    def __init__(self) -> None:
        self._subscriptions: list[Subscription] = []

    @property
    def declarations(self) -> tuple[Subscription, ...]:
        return tuple(self._subscriptions)

    @overload
    def subscriber(
        self,
        event: RedisListEvent[Payload],
        /,
        *,
        subscription: ListSub[Literal[False]] | None = None,
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[Payload, _Parameters], _Result]],
        Callable[Concatenate[Payload, _Parameters], _Result],
    ]: ...

    @overload
    def subscriber(
        self,
        event: RedisListEvent[Payload],
        /,
        *,
        subscription: ListSub[Literal[True]],
        max_workers: int | None = None,
    ) -> Callable[
        [Callable[Concatenate[list[Payload], _Parameters], _Result]],
        Callable[Concatenate[list[Payload], _Parameters], _Result],
    ]: ...

    def subscriber(
        self,
        event: RedisListEvent[Payload],
        /,
        *,
        subscription: ListSub[bool] | None = None,
        max_workers: int | None = None,
    ) -> Callable[[_Handler], _Handler]:
        target = ListSub(event.list) if subscription is None else subscription
        if target.name != event.list:
            raise ValueError(f"The subscriber must use Redis list {event.list!r}.")

        def decorate(handler: _Handler) -> _Handler:
            declaration = Subscription(target, max_workers, handler)
            self._subscriptions.append(declaration)
            return handler

        return decorate
