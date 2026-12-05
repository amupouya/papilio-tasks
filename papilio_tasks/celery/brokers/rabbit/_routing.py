from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeGuard

from celery.app.task import Task

from ._native import Celery, Queue


def _is_route_sequence(value: object) -> TypeGuard[list[object] | tuple[object, ...]]:
    return isinstance(value, (list, tuple))


class Routing:
    """Install named RabbitMQ queues and fallback routes in native Celery config."""

    def __init__(self, app: Celery[Task[..., Any]]) -> None:
        self._app = app
        self._routes: dict[str, str] = {}
        self._implicit_queues: dict[str, Queue] = {}

    def include(self, destinations: Mapping[str, str | Queue]) -> None:
        if not destinations:
            return

        amqp = self._app.amqp
        native_queues = amqp.queues
        queues = dict(native_queues)
        implicit_queues = self._implicit_queues.copy()
        for destination in destinations.values():
            if isinstance(destination, Queue):
                name = destination.name
                normalized = amqp.Queues([destination])[name]
                existing = queues.get(name)
                if existing is None or existing is implicit_queues.get(name):
                    queues[name] = normalized
                    implicit_queues.pop(name, None)
                elif existing.as_dict(recurse=True) != normalized.as_dict(recurse=True):
                    raise ValueError(
                        f"Conflicting declarations for Celery queue {name!r}."
                    )

        aliases = {queue.as_dict().get("alias") for queue in queues.values()}
        routes = self._routes.copy()
        for task_name, destination in destinations.items():
            name = destination if isinstance(destination, str) else destination.name
            routes[task_name] = name
            if name not in queues and name not in aliases:
                queue = native_queues.new_missing(name)
                queues[name] = queue
                implicit_queues[name] = queue

        conf = self._app.conf
        configured: object = conf.task_routes
        configured_routes = (
            configured if _is_route_sequence(configured) else (configured,)
        )
        app_routes = [
            route
            for route in configured_routes
            if route is not None and route is not self._routes
        ]
        if any(native_queues.get(name) is not queue for name, queue in queues.items()):
            # The native setter refreshes the worker's default consumption set.
            amqp.queues = queues  # pyright: ignore[reportAttributeAccessIssue]
            queue_config = tuple(queues.values())
            conf.update(task_queues=queue_config, task_routes=[*app_routes, routes])
        else:
            conf.update(task_routes=[*app_routes, routes])
        self._routes = routes
        self._implicit_queues = implicit_queues
