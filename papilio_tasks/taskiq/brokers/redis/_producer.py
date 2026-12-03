from collections.abc import AsyncGenerator, Callable, Coroutine, Mapping
from contextlib import asynccontextmanager
from types import FunctionType
from typing import ParamSpec, TypeVar, cast, get_type_hints, overload

from taskiq.abc.broker import AsyncBroker
from taskiq.kicker import AsyncKicker
from taskiq.task import AsyncTaskiqTask

from ._router import Route

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")
_Registrations = Mapping[Callable[..., object], tuple[Route, type[object] | None]]


class RedisProducer:
    """Send tasks with the module destinations resolved by a RedisApp."""

    def __init__(self, broker: AsyncBroker, registrations: _Registrations) -> None:
        self._broker = broker
        self._registrations = registrations

    def kicker(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AsyncKicker[_Parameters, _Result]:
        """Build a native kicker with the resolved queue and independent labels."""
        registration = (
            self._registrations.get(handler)
            if isinstance(handler, FunctionType)
            else None
        )
        if registration is None:
            raise ValueError(f"Task {handler!r} is not registered with this producer.")
        route, return_type = registration
        result_type = cast("type[_Result] | None", return_type)
        return AsyncKicker(
            route.name, self._broker, {"queue_name": route.queue}, result_type
        )

    @overload
    async def send(
        self,
        handler: Callable[_Parameters, Coroutine[object, object, _Result]],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    @overload
    async def send(
        self,
        handler: Callable[_Parameters, _Result],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    async def send(
        self,
        handler: Callable[_Parameters, object],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> object:
        """Publish a registered task using the producer's existing broker."""
        kicker = self.kicker(handler)
        return await kicker.kiq(*args, **kwargs)


@asynccontextmanager
async def open_producer(
    factory: Callable[[], AsyncBroker], routes: Mapping[str, Route]
) -> AsyncGenerator[RedisProducer, None]:
    broker = factory()
    try:
        registrations = {
            route.handler: (route, get_type_hints(route.handler).get("return"))
            for route in routes.values()
        }
        producer = RedisProducer(broker, registrations)
        await broker.startup()
        try:
            yield producer
        finally:
            registrations.clear()
    finally:
        await broker.shutdown()
