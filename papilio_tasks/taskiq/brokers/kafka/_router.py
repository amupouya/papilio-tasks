from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, Unpack, cast, overload

from ...options import TaskOptions
from ...schedulers.triggers import Cron, Interval

_Task = TypeVar("_Task", bound=Callable[..., object])


def validate_topic(topic: str) -> str:
    allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
    if (
        not topic
        or topic in {".", ".."}
        or len(topic) > 249
        or any(character not in allowed for character in topic)
    ):
        raise ValueError(f"Invalid Kafka topic {topic!r}.")
    return topic


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    topic: str
    schedule: Cron | Interval | None
    labels: Mapping[str, object]


@dataclass(frozen=True, slots=True)
class Declaration:
    handler: Callable[..., object]
    topic: str | None
    options: TaskOptions


@dataclass(frozen=True, slots=True, eq=False)
class KafkaRouter:
    """Collect a feature's task functions and default Kafka topic."""

    topic: str | None = None
    _tasks: list[Declaration] = field(
        default_factory=list[Declaration], init=False, repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        return tuple(
            (cast(FunctionType, task.handler), task.topic) for task in self._tasks
        )

    @property
    def declarations(self) -> tuple[Declaration, ...]:
        return tuple(self._tasks)

    @overload
    def task(
        self,
        handler: _Task,
        /,
        *,
        topic: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task: ...

    @overload
    def task(
        self, /, *, topic: str | None = None, **options: Unpack[TaskOptions]
    ) -> Callable[[_Task], _Task]: ...

    def task(
        self,
        handler: _Task | None = None,
        /,
        *,
        topic: str | None = None,
        **options: Unpack[TaskOptions],
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task with an optional topic, name, schedule and native labels."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("KafkaRouter requires Python task functions.")
            declaration = Declaration(original, topic, options)
            self._tasks.append(declaration)
            return function

        if handler is None:
            return declare
        return declare(handler)
