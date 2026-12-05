from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypedDict

from celery import Celery
from celery.app.task import Task

from ._definition import Periodic, Schedule


class BeatEntry(TypedDict):
    task: str
    schedule: Schedule
    args: tuple[object, ...]
    kwargs: dict[str, object]
    options: dict[str, object]


class PeriodicRegistration:
    """Compose module entries into the native Beat configuration at startup."""

    def __init__(self, app: Celery[Task[..., Any]]) -> None:
        self._app = app
        self._names: set[str] = set()

    def prepare(
        self, periodic: Mapping[str, Periodic]
    ) -> tuple[dict[str, object], set[str]] | None:
        if not periodic:
            return None

        entries: dict[str, BeatEntry] = {}
        for task_name, declaration in periodic.items():
            name = declaration.name if declaration.name is not None else task_name
            if name in self._names or name in entries:
                raise ValueError(
                    f"Celery Beat entry {name!r} is already declared on this app."
                )
            entries[name] = {
                "task": task_name,
                "schedule": declaration.schedule,
                "args": declaration.args,
                "kwargs": dict(declaration.kwargs),
                "options": dict(declaration.options),
            }
        configured: Mapping[str, object] = self._app.conf.beat_schedule
        schedule = dict(configured)
        for name, entry in entries.items():
            schedule.setdefault(name, entry)
        return schedule, set(entries)

    def include(self, plan: tuple[dict[str, object], set[str]] | None) -> None:
        if plan is None:
            return
        schedule, names = plan
        self._app.conf.update(beat_schedule=schedule)
        self._names.update(names)
