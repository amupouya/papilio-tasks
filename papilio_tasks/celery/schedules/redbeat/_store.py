from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any, Protocol, Self

from celery import Celery
from celery.schedules import BaseSchedule
from celery.schedules import schedule as interval_schedule

from .._definition import Schedule
from ._native import RedBeatSchedulerEntry, initialize_settings


class RedBeatEntry(Protocol):
    """The native RedBeat entry fields available to schedule callers."""

    name: str | None
    task: str | None
    schedule: BaseSchedule | None
    enabled: bool
    last_run_at: datetime | None
    total_run_count: int

    @property
    def args(self) -> Sequence[object] | None: ...

    @property
    def kwargs(self) -> Mapping[str, object] | None: ...

    @property
    def options(self) -> Mapping[str, object] | None: ...

    def save(self) -> Self: ...


class RedBeatStore:
    """Manage Redis-backed entries. Beat reapplies static configuration on startup."""

    def __init__(self, app: Celery[Any]) -> None:
        self._app = app
        initialize_settings(app)

    def get(self, name: str) -> RedBeatEntry:
        """Return the entry or raise RedBeat's native KeyError."""
        key = RedBeatSchedulerEntry.generate_key(self._app, name)
        return RedBeatSchedulerEntry.from_key(key, app=self._app)  # pyright: ignore[reportUnknownMemberType,reportUnknownVariableType]

    def pause(self, name: str) -> RedBeatEntry:
        entry = self.get(name)
        entry.enabled = False
        return entry.save()

    def resume(self, name: str) -> RedBeatEntry:
        entry = self.get(name)
        entry.enabled = True
        return entry.save()

    def reschedule(self, name: str, schedule: Schedule) -> RedBeatEntry:
        """Change the schedule while RedBeat preserves the last execution time."""
        entry = self.get(name)
        if isinstance(schedule, BaseSchedule):
            updated = schedule
            updated.app = self._app
        else:
            updated = interval_schedule(schedule, app=self._app)
        entry.schedule = updated
        return entry.save()
