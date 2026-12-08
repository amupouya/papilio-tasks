from __future__ import annotations

from typing import Unpack

from ..._tools.app_options import AppOptions
from ..._tools.registration import TaskRegistration
from ..._tools.routing import TaskRoutes
from ._native import Celery
from ._router import InMemoryRouter


class InMemoryApp(Celery):  # pyright: ignore[reportMissingTypeArgument]
    """A native Celery application with an in-process Kombu broker by default."""

    def __init__(
        self, *, broker: str = "memory://", **options: Unpack[AppOptions]
    ) -> None:
        super().__init__(broker=broker, **options)  # pyright: ignore[reportArgumentType]
        routes = TaskRoutes(self)
        self._registration = TaskRegistration(self, routes.configure_named)

    def include_router(self, router: InMemoryRouter) -> None:
        """Register a feature's tasks and named queues during startup."""
        self._registration.include(router)
