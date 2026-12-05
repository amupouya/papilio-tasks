from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from celery.app.task import Task

from ..._tools.routing import TaskRoutes, add_named_queues
from ._native import Celery, Queue


class Routing:
    """Install named RabbitMQ queues and fallback routes in native Celery config."""

    def __init__(self, app: Celery[Task[..., Any]]) -> None:
        self._app = app
        self._routes = TaskRoutes(app)
        self._implicit_queues: dict[str, Queue] = {}

    def include(self, destinations: Mapping[str, str | Queue]) -> None:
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

        routes = {
            task_name: destination if isinstance(destination, str) else destination.name
            for task_name, destination in destinations.items()
        }
        added = add_named_queues(native_queues, queues, routes.values())
        implicit_queues.update(added)
        self._routes.configure(routes, queues)
        self._implicit_queues = implicit_queues
