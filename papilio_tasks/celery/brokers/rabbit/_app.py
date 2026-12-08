from __future__ import annotations

from typing import Unpack

from ..._tools.app_options import AppOptions
from ..._tools.queue_routes import QueueRoutes
from ..._tools.registration import TaskRegistration
from ._native import Celery
from ._router import RabbitRouter


class RabbitApp(Celery):  # pyright: ignore[reportMissingTypeArgument]
    """A native Celery application with feature router registration."""

    def __init__(
        self,
        url: str | None = None,
        *,
        broker: str | None = None,
        **options: Unpack[AppOptions],
    ) -> None:
        broker_url = url if url is not None else broker
        super().__init__(broker=broker_url, **options)  # pyright: ignore[reportArgumentType]
        routing = QueueRoutes(self)
        self._registration = TaskRegistration(self, routing.include)

    def include_router(self, router: RabbitRouter) -> None:
        """Register a feature's tasks and fallback destinations during startup."""
        self._registration.include(router)
