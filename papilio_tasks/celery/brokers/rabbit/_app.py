from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ._native import Celery
from ._router import RabbitRouter
from ._routing import Routing


class RabbitApp(Celery):  # pyright: ignore[reportMissingTypeArgument]
    """A native Celery application with feature router registration."""

    def __init__(
        self, url: str | None = None, *, broker: str | None = None, **options: Any
    ) -> None:
        broker_url = url if url is not None else broker
        super().__init__(broker=broker_url, **options)
        self._routers: set[RabbitRouter] = set()
        self._routing = Routing(self)

    def include_router(self, router: RabbitRouter) -> None:
        """Register a feature's tasks and fallback destinations during startup."""
        if router in self._routers:
            return

        declarations = router._declarations()  # pyright: ignore[reportPrivateUsage]
        tasks = self.tasks
        for name, _ in declarations:
            if name in tasks:
                raise ValueError(
                    f"Celery task {name!r} is already registered on this app."
                )

        try:
            for name, declaration in declarations:
                register: Callable[[Callable[..., object]], object] = self.task(
                    name=name, shared=False, lazy=False, **declaration.options
                )
                register(declaration.function)
            destinations = {
                name: declaration.queue
                for name, declaration in declarations
                if declaration.queue is not None
            }
            self._routing.include(destinations)
        except Exception:
            for name, _ in declarations:
                tasks.pop(name, None)
            raise

        self._routers.add(router)
