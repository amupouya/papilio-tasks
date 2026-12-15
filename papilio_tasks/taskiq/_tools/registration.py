from collections.abc import Callable, Iterable, Mapping
from functools import update_wrapper
from types import FunctionType
from typing import Generic, Protocol, TypeVar, cast

from ..options import TaskOptions
from ..schedulers.triggers import Cron, Interval
from .retry import RETRY_LABELS, retry_labels


class _Route(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def handler(self) -> Callable[..., object]: ...


_R = TypeVar("_R", bound=_Route)


class RouteTable(Generic[_R]):
    """Validate a whole router before extending either index."""

    def __init__(self) -> None:
        self.by_name: dict[str, _R] = {}
        self._handlers: set[Callable[..., object]] = set()

    def include(self, routes: Iterable[_R]) -> None:
        pending: dict[str, _R] = {}
        handlers: set[Callable[..., object]] = set()
        for route in routes:
            name = route.name
            if name in self.by_name or name in pending:
                raise ValueError(f"Task {name!r} is already registered.")
            if route.handler in self._handlers or route.handler in handlers:
                raise ValueError(f"Task handler for {name!r} is already registered.")
            pending[name] = route
            handlers.add(route.handler)
        self.by_name.update(pending)
        self._handlers.update(handlers)


def registration_name(handler: Callable[..., object], options: TaskOptions) -> str:
    name = options.get("name")
    if name is None:
        name = f"{handler.__module__}:{handler.__name__}"
    if not name.strip():
        raise ValueError("A task name must be nonempty.")
    return name


def registration_options(
    name: str, options: TaskOptions, *, route_labels: set[str] | None = None
) -> tuple[Cron | Interval | None, dict[str, object]]:
    schedule = cast("Mapping[str, object]", options).get("schedule")
    if schedule is not None and not isinstance(schedule, (Cron, Interval)):
        raise TypeError(f"Task {name!r} requires a Cron or Interval schedule.")
    declared = options.get("labels", {})
    labels = dict(declared)
    reserved = {"task_name", "func"}
    if route_labels:
        reserved.update(route_labels)
    if schedule is not None:
        reserved.add("schedule")
    if "retry" in options:
        reserved.update(RETRY_LABELS)
    conflicts = reserved.intersection(labels)
    if conflicts:
        raise ValueError(f"Task {name!r} uses reserved labels {sorted(conflicts)}.")
    if "retry" in options:
        retry = retry_labels(options["retry"])
        labels.update(retry)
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
