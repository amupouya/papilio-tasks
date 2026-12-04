from collections.abc import AsyncGenerator, Callable, Coroutine, Iterable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from typing import ParamSpec, TypeVar, cast, overload

from taskiq.decor import AsyncTaskiqDecoratedTask
from taskiq.task import AsyncTaskiqTask

from ..._tools.wire import validate_wire_arguments
from ._broker import BrokerFactory, build_broker
from ._topology import Route

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class RabbitProducer:
    """Send tasks using the destinations resolved by a RabbitApp."""

    def __init__(
        self, tasks: Mapping[int, AsyncTaskiqDecoratedTask[..., object]]
    ) -> None:
        self._tasks = tasks

    @overload
    async def send(
        self,
        task: Callable[_Parameters, Coroutine[object, object, _Result]],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    @overload
    async def send(
        self,
        task: Callable[_Parameters, _Result],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> AsyncTaskiqTask[_Result]: ...

    async def send(
        self,
        task: Callable[_Parameters, object],
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> object:
        """Publish a registered task. Raises ValueError for an unknown task."""
        task_id = id(task)
        registered = self._tasks.get(task_id)
        if registered is None or registered.original_func is not task:
            raise ValueError(f"Task {task!r} is not registered with this producer.")

        validate_wire_arguments(task, args, kwargs)
        # Native registrations are indexed by the identity of this same function.
        typed = cast(AsyncTaskiqDecoratedTask[_Parameters, object], registered)
        delivery = await typed.kiq(*args, **kwargs)
        return delivery


@asynccontextmanager
async def open_producer(
    url: str, factory: BrokerFactory, routes: Iterable[Route]
) -> AsyncGenerator[RabbitProducer, None]:
    exchanges: dict[str, list[Route]] = {}
    for route in routes:
        exchanges.setdefault(route.exchange.name, []).append(route)

    tasks: dict[int, AsyncTaskiqDecoratedTask[..., object]] = {}
    async with AsyncExitStack() as stack:
        for exchange_routes in exchanges.values():
            broker, registered = build_broker(url, factory, exchange_routes)
            stack.push_async_callback(broker.shutdown)
            await broker.startup()
            tasks.update(registered)
        yield RabbitProducer(tasks)
