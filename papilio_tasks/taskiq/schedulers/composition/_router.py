from collections.abc import Callable
from dataclasses import dataclass
from typing import ParamSpec

from ._triggers import Trigger

_Parameters = ParamSpec("_Parameters")


@dataclass(frozen=True, slots=True)
class Declaration:
    task: Callable[..., object]
    trigger: Trigger
    args: tuple[object, ...]
    kwargs: dict[str, object]


class ScheduleRouter:
    """Collect a feature's schedules for tasks registered on a sending broker."""

    def __init__(self) -> None:
        self._declarations: list[Declaration] = []

    def add(
        self,
        task: Callable[_Parameters, object],
        trigger: Trigger,
        /,
        *args: _Parameters.args,
        **kwargs: _Parameters.kwargs,
    ) -> None:
        """Declare a schedule with the arguments the task receives."""
        self._declarations.append(Declaration(task, trigger, args, kwargs))

    @property
    def declarations(self) -> tuple[Declaration, ...]:
        """Return the schedules declared through this router."""
        return tuple(self._declarations)
