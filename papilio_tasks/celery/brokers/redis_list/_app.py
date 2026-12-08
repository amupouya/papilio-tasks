from __future__ import annotations

from typing import Unpack

from ..._tools.app_options import AppOptions
from ..._tools.registration import TaskRegistration
from ..._tools.routing import TaskRoutes
from ._native import Celery
from ._router import RedisListRouter


class RedisListApp(Celery):  # pyright: ignore[reportMissingTypeArgument]
    """A native Celery application for Redis List feature routers."""

    def __init__(
        self,
        url: str | None = None,
        *,
        broker: str | None = None,
        **options: Unpack[AppOptions],
    ) -> None:
        broker_url = url if url is not None else broker
        super().__init__(broker=broker_url, **options)  # pyright: ignore[reportArgumentType]
        routes = TaskRoutes(self)
        self._registration = TaskRegistration(self, routes.configure_named)

    def include_router(self, router: RedisListRouter) -> None:
        """Register a feature's tasks and named queues during startup."""
        self._registration.include(router)
