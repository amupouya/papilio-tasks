from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, TypeGuard

from celery import Celery
from celery.app.amqp import Queues
from celery.app.task import Task
from kombu.entity import Queue


def _is_route_sequence(value: object) -> TypeGuard[list[object] | tuple[object, ...]]:
    return isinstance(value, (list, tuple))


def add_named_queues(
    native: Queues, queues: dict[str, Queue], names: Iterable[str]
) -> dict[str, Queue]:
    aliases = {queue.as_dict().get("alias") for queue in queues.values()}
    added: dict[str, Queue] = {}
    for name in names:
        if name not in queues and name not in aliases:
            queue = native.new_missing(name)
            queues[name] = queue
            added[name] = queue
    return added


class TaskRoutes:
    """Keep application routes ahead of one startup-composed fallback map."""

    def __init__(self, app: Celery[Task[..., Any]]) -> None:
        self._app = app
        self._fallbacks: dict[str, str] = {}

    def configure_named(self, destinations: Mapping[str, str]) -> None:
        native_queues = self._app.amqp.queues
        queues = dict(native_queues)
        values = destinations.values()
        add_named_queues(native_queues, queues, values)
        self.configure(destinations, queues)

    def configure(
        self, destinations: Mapping[str, str], queues: dict[str, Queue]
    ) -> None:
        amqp = self._app.amqp
        native_queues = amqp.queues
        conf = self._app.conf
        configured: object = conf.task_routes
        configured_routes = (
            configured if _is_route_sequence(configured) else (configured,)
        )
        app_routes = [
            route
            for route in configured_routes
            if route is not None and route is not self._fallbacks
        ]
        fallbacks = self._fallbacks.copy()
        fallbacks.update(destinations)
        if any(native_queues.get(name) is not queue for name, queue in queues.items()):
            # The native setter refreshes the worker's default consumption set.
            amqp.queues = queues  # pyright: ignore[reportAttributeAccessIssue]
            values = queues.values()
            queue_config = tuple(values)
            conf.update(task_queues=queue_config, task_routes=[*app_routes, fallbacks])
        else:
            conf.update(task_routes=[*app_routes, fallbacks])
        self._fallbacks = fallbacks
