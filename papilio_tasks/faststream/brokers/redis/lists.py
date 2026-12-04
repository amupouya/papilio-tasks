from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Concatenate, Literal, ParamSpec, TypeVar, overload

from ..._events import Event
from ._app import RedisApplication
from ._event import Payload, event_headers, outbox_headers, stored_message
from ._native import ListSub, RedisBroker
from ._router import FeatureRouter, Handler, Registrar

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


@dataclass(frozen=True, slots=True)
class RedisListEvent(Event[Payload]):
    list: str = field(kw_only=True)

    def __post_init__(self) -> None:
        if not self.name or not self.list:
            raise ValueError("A Redis list event requires a name and a list.")

    def outbox_headers(self) -> dict[str, str]:
        return outbox_headers(self.name, self.list, "list")


class RedisListRouter(FeatureRouter):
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
    ) -> Callable[[Handler], Handler]:
        target = ListSub(event.list) if subscription is None else subscription
        if target.name != event.list:
            raise ValueError(f"The subscriber must use Redis list {event.list!r}.")

        def register(broker: Registrar, handler: Callable[..., object]) -> None:
            subscriber = broker.subscriber(list=target, max_workers=max_workers)
            subscriber(handler)

        return self._subscriber(event.list, register, key=event.list)


class RedisListProducer:
    def __init__(self, broker: RedisBroker) -> None:
        self._broker = broker

    async def publish(
        self,
        event: RedisListEvent[Payload],
        payload: Payload,
        /,
        *,
        headers: Mapping[str, object] | None = None,
        correlation_id: str | None = None,
    ) -> int:
        """Append an event and return the new list length."""
        message_headers = event_headers(event.name, headers)
        return await self._broker.publish(
            payload,
            list=event.list,
            headers=message_headers,
            correlation_id=correlation_id,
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
        destination, message_headers = stored_message(headers, content_type, "list")
        length = await self._broker.publish(
            payload,
            list=destination,
            headers=message_headers,
            correlation_id=correlation_id,
        )
        if length < 1:
            raise RuntimeError(
                f"Redis did not confirm the append to list {destination!r}."
            )


class RedisListApp(RedisApplication[RedisListRouter, RedisListProducer]):
    def __init__(
        self, url: str, *, broker_factory: Callable[[str], RedisBroker] = RedisBroker
    ) -> None:
        super().__init__(url, broker_factory, RedisListProducer)
