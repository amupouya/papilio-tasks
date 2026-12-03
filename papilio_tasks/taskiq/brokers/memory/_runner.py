from collections.abc import Callable, Mapping
from types import FunctionType
from typing import ParamSpec, TypeVar, cast

from taskiq.decor import AsyncTaskiqDecoratedTask

_Parameters = ParamSpec("_Parameters")
_Result = TypeVar("_Result")


class InMemoryRunner:
    """Look up native Taskiq task handles for one active in-memory run."""

    def __init__(
        self, tasks: Mapping[FunctionType, AsyncTaskiqDecoratedTask[..., object]]
    ) -> None:
        self._tasks = tasks

    def task(
        self, handler: Callable[_Parameters, _Result], /
    ) -> AsyncTaskiqDecoratedTask[_Parameters, _Result]:
        """Return the handle for a registered function while this run is active."""
        registered = (
            self._tasks.get(handler) if isinstance(handler, FunctionType) else None
        )
        if registered is None:
            raise ValueError(f"Task {handler!r} is not registered in this active run.")
        return cast(AsyncTaskiqDecoratedTask[_Parameters, _Result], registered)
