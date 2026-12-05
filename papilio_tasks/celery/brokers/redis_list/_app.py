from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ..._tools.registration import TaskRegistration
from ..._tools.routing import TaskRoutes, add_named_queues
from ._native import Celery
from ._router import RedisListRouter


class RedisListApp(Celery):  # pyright: ignore[reportMissingTypeArgument]
    """A native Celery application for Redis List feature routers."""

    def __init__(
        self, url: str | None = None, *, broker: str | None = None, **options: Any
    ) -> None:
        broker_url = url if url is not None else broker
        super().__init__(broker=broker_url, **options)
        self._routes = TaskRoutes(self)
        self._registration = TaskRegistration(self, self._include_routes)

    def include_router(self, router: RedisListRouter) -> None:
        """Register a feature's tasks and named queues during startup."""
        self._registration.include(router)

    def _include_routes(self, destinations: Mapping[str, str]) -> None:
        native_queues = self.amqp.queues
        queues = dict(native_queues)
        add_named_queues(native_queues, queues, destinations.values())
        self._routes.configure(destinations, queues)
