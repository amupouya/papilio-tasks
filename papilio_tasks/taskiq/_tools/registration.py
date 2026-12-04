from collections.abc import Callable, Mapping
from functools import update_wrapper
from types import FunctionType
from typing import cast

from ..options import TaskOptions
from ..schedulers.triggers import Cron, Interval
from .retry import RETRY_LABELS, retry_labels


def registration_name(handler: Callable[..., object], options: TaskOptions) -> str:
    name = options.get("name")
    if name is None:
        name = f"{handler.__module__}:{handler.__name__}"
    if not name.strip():
        raise ValueError("A task name must be nonempty.")
    return name


def registration_options(
    name: str, options: TaskOptions, *, route_labels: set[str]
) -> tuple[Cron | Interval | None, dict[str, object]]:
    schedule = cast("Mapping[str, object]", options).get("schedule")
    if schedule is not None and not isinstance(schedule, (Cron, Interval)):
        raise TypeError(f"Task {name!r} requires a Cron or Interval schedule.")
    labels = dict(options.get("labels", {}))
    reserved = route_labels | {"task_name", "func"}
    if schedule is not None:
        reserved.add("schedule")
    if "retry" in options:
        reserved.update(RETRY_LABELS)
    conflicts = reserved.intersection(labels)
    if conflicts:
        raise ValueError(f"Task {name!r} uses reserved labels {sorted(conflicts)}.")
    if "retry" in options:
        labels.update(retry_labels(options["retry"]))
    return schedule, labels


def copy_task_function(handler: FunctionType) -> FunctionType:
    """Keep Taskiq's native registration changes on a separate function."""
    function = FunctionType(
        handler.__code__,
        handler.__globals__,
        handler.__name__,
        handler.__defaults__,
        handler.__closure__,
    )
    update_wrapper(function, handler)
    function.__kwdefaults__ = handler.__kwdefaults__
    return function
