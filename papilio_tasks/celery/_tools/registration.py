from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Generic, TypeVar

from celery import Celery
from celery.app.task import Task

from ..schedules._registration import PeriodicRegistration
from .declarations import TaskDeclarations

Destination = TypeVar("Destination")


class TaskRegistration(Generic[Destination]):
    """Bind feature declarations to one Celery registry during application startup."""

    def __init__(
        self,
        app: Celery[Task[..., Any]],
        configure_routes: Callable[[Mapping[str, Destination]], None],
    ) -> None:
        self._app = app
        self._configure_routes = configure_routes
        self._periodic = PeriodicRegistration(app)
        self._routers: set[TaskDeclarations[Destination]] = set()

    def include(self, router: TaskDeclarations[Destination]) -> None:
        if router in self._routers:
            return

        declarations = router._declarations()  # pyright: ignore[reportPrivateUsage]
        tasks = self._app.tasks
        for name, _ in declarations:
            if name in tasks:
                raise ValueError(
                    f"Celery task {name!r} is already registered on this app."
                )

        periodic = {
            name: declaration.periodic
            for name, declaration in declarations
            if declaration.periodic is not None
        }
        beat_schedule = self._periodic.prepare(periodic)
        try:
            for name, declaration in declarations:
                register: Callable[[Callable[..., object]], object] = self._app.task(
                    name=name, shared=False, lazy=False, **declaration.options
                )
                register(declaration.function)
            destinations = {
                name: declaration.queue
                for name, declaration in declarations
                if declaration.queue is not None
            }
            if destinations:
                self._configure_routes(destinations)
            self._periodic.include(beat_schedule)
        except Exception:
            for name, _ in declarations:
                tasks.pop(name, None)
            raise

        self._routers.add(router)
