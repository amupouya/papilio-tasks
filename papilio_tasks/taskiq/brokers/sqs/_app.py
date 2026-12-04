from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from functools import partial
from types import FunctionType
from typing import TYPE_CHECKING, Generic, TypeVar, cast

from ... import schedulers
from ..._tools.registration import (
    copy_task_function,
    registration_name,
    registration_options,
)
from ...schedulers._inline import store_inline_schedules
from ._binding import SQSBinding
from ._producer import SQSProducer, open_producer
from ._router import Route, SQSRouter, validate_queue_name

if TYPE_CHECKING:
    from taskiq import ScheduleSource


_Broker = TypeVar("_Broker", bound=SQSBinding)


class SQSApp(Generic[_Broker]):
    """Compose module routers using either supported native SQS adapter."""

    def __init__(
        self, *, queue: str, broker_factory: Callable[[tuple[str, ...]], _Broker]
    ) -> None:
        self._queue = validate_queue_name(queue)
        self._broker_factory = broker_factory
        self._routes: dict[str, Route] = {}

    def include_router(self, router: SQSRouter) -> None:
        """Resolve task, router and app routing defaults in that order."""
        queue = (
            self._queue if router.queue is None else validate_queue_name(router.queue)
        )
        routes = self._routes.copy()
        handlers = {route.handler for route in routes.values()}
        for declaration in router.declarations:
            handler = declaration.handler
            options = declaration.options
            name = registration_name(handler, options)
            if name in routes:
                raise ValueError(f"Task {name!r} is already registered.")
            if handler in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            override, group = declaration.queue, declaration.group_id
            destination = queue if override is None else validate_queue_name(override)
            group_id = router.group_id if group is None else group
            schedule, labels = registration_options(
                name, options, route_labels={"queue", "queue_name", "group_id"}
            )
            routes[name] = Route(handler, name, destination, group_id, schedule, labels)
            handlers.add(handler)
        self._routes = routes

    def _broker(self, queues: tuple[str, ...]) -> _Broker:
        broker = self._broker_factory(queues)
        if set(broker.queue_names) != set(queues):
            raise ValueError("SQS broker factory must configure the selected queues.")
        return broker

    def create_broker(self, *, queues: Sequence[str] | str | None = None) -> _Broker:
        """Create a worker for all registered queues or a selection."""
        available = tuple(dict.fromkeys(route.queue for route in self._routes.values()))
        if queues is None:
            selected = available
        elif isinstance(queues, str):
            selected = (queues,)
        else:
            selected = tuple(dict.fromkeys(queues))
        destinations = set(selected)
        if not destinations or destinations.difference(available):
            raise ValueError("SQS worker requires queues with registered tasks.")
        broker = self._broker(selected)
        routes = [
            route for route in self._routes.values() if route.queue in destinations
        ]
        for route in routes:
            original = cast(FunctionType, route.handler)
            handler = copy_task_function(original)
            labels = route.labels(broker.queue_label)
            broker.register_task(handler, task_name=route.name, **labels)
        inline = {
            route.name: route.schedule for route in routes if route.schedule is not None
        }
        if inline:
            store_inline_schedules(broker, inline)
        return broker

    def create_scheduler(
        self,
        *,
        queues: Sequence[str] | str | None = None,
        sources: Sequence["ScheduleSource"] = (),
        labels: bool = False,
    ) -> schedulers.Scheduler:
        """Create a Taskiq scheduler for the selected destinations."""
        broker = self.create_broker(queues=queues)
        return schedulers.Scheduler(broker, sources=sources, labels=labels)

    def producer(self) -> AbstractAsyncContextManager[SQSProducer]:
        """Open one broker for all queues in the sending process lifespan."""
        queues = tuple(dict.fromkeys(route.queue for route in self._routes.values()))
        factory = partial(self._broker, queues or (self._queue,))
        return open_producer(factory, self._routes)
