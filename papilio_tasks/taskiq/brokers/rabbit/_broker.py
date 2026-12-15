from __future__ import annotations

from collections.abc import Callable
from typing import TYPE_CHECKING

from ...schedulers._inline import store_inline_schedules
from ._native import AioPikaBroker, Exchange, Queue
from ._topology import Route

if TYPE_CHECKING:
    from taskiq.decor import AsyncTaskiqDecoratedTask

BrokerFactory = Callable[[str, Exchange, list[Queue]], AioPikaBroker]


def create_broker(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
    return AioPikaBroker(url, exchange=exchange, task_queues=queues)


def build_broker(
    url: str, factory: BrokerFactory, routes: list[Route]
) -> tuple[AioPikaBroker, dict[int, AsyncTaskiqDecoratedTask[..., object]]]:
    exchange = routes[0].exchange
    queue_map = {route.queue.name: route.queue for route in routes}
    values = queue_map.values()
    queues = list(values)
    broker = factory(url, exchange, queues)
    tasks: dict[int, AsyncTaskiqDecoratedTask[..., object]] = {}
    for route in routes:
        task = broker.register_task(
            route.handler,
            task_name=route.name,
            queue_name=route.routing_key,
            **route.labels,
        )
        tasks[id(route.handler)] = task
    inline = {
        route.name: route.schedule for route in routes if route.schedule is not None
    }
    if inline:
        store_inline_schedules(broker, inline)
    return broker, tasks
