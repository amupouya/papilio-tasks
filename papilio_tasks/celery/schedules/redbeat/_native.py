from __future__ import annotations

from typing import Any

from celery import Celery

try:
    from redbeat.schedulers import (  # pyright: ignore[reportMissingTypeStubs]
        RedBeatSchedulerEntry,
        ensure_conf,  # pyright: ignore[reportUnknownVariableType]
    )
except ModuleNotFoundError as error:
    if error.name != "redbeat":
        raise
    raise ModuleNotFoundError(
        "RedBeat schedule management requires papilio-tasks[celery-redbeat].",
        name=error.name,
    ) from error


def initialize_settings(app: Celery[Any]) -> None:
    ensure_conf(app)


__all__ = ["RedBeatSchedulerEntry", "initialize_settings"]
