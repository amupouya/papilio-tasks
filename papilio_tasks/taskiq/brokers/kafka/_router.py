from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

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


@dataclass(frozen=True, slots=True, eq=False)
class KafkaRouter:
    """Collect a feature's task functions and default Kafka topic."""

    topic: str | None = None
    _tasks: list[tuple[FunctionType, str | None]] = field(
        default_factory=list[tuple[FunctionType, str | None]], init=False, repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(self, /, *, topic: str | None = None) -> Callable[[_Task], _Task]: ...

    def task(
        self, handler: _Task | None = None, /, *, topic: str | None = None
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task and optionally override the router's topic."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("KafkaRouter requires Python task functions.")
            self._tasks.append((original, topic))
            return function

        if handler is None:
            return declare
        return declare(handler)
