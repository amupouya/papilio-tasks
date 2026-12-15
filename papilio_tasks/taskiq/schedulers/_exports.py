from importlib import import_module
from typing import TYPE_CHECKING

from .triggers import At, Cron, Interval, Trigger

if TYPE_CHECKING:
    from .composition import (
        ScheduleConflictError,
        ScheduleHandle,
        Scheduler,
        ScheduleRouter,
    )

__all__ = [
    "At",
    "Cron",
    "Interval",
    "ScheduleConflictError",
    "ScheduleHandle",
    "ScheduleRouter",
    "Scheduler",
    "Trigger",
]


def __getattr__(name: str) -> object:
    if name not in __all__:
        raise AttributeError(f"module {__package__!r} has no attribute {name!r}")
    module = import_module(".composition", __package__)
    return getattr(module, name)
