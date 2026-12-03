from collections.abc import Callable
from dataclasses import dataclass, field
from types import FunctionType
from typing import TypeVar, overload

_Task = TypeVar("_Task", bound=Callable[..., object])


def validate_subject(subject: str, *, subscription: bool = False) -> str:
    tokens = subject.split(".")
    for index, token in enumerate(tokens):
        if not token or any(character.isspace() for character in token):
            raise ValueError(f"Invalid NATS subject {subject!r}.")
        wildcard = "*" in token or ">" in token
        valid_wildcard = subscription and (
            token == "*" or (token == ">" and index == len(tokens) - 1)
        )
        if wildcard and not valid_wildcard:
            raise ValueError(f"Invalid NATS subject {subject!r}.")
    return subject


def matches_subject(pattern: str, subject: str) -> bool:
    expected = pattern.split(".")
    actual = subject.split(".")
    for token, value in zip(expected, actual, strict=False):
        if token == ">":
            return True
        if token != "*" and token != value:
            return False
    return len(expected) == len(actual) and expected[-1] != ">"


@dataclass(frozen=True, slots=True)
class Route:
    handler: Callable[..., object]
    name: str
    subject: str


@dataclass(frozen=True, slots=True, eq=False)
class NatsRouter:
    """Collect a feature's task functions and default NATS subject."""

    subject: str | None = None
    _tasks: list[tuple[FunctionType, str | None]] = field(
        default_factory=list[tuple[FunctionType, str | None]], init=False, repr=False
    )

    @property
    def tasks(self) -> tuple[tuple[FunctionType, str | None], ...]:
        """Return a snapshot of the feature's declarations."""
        return tuple(self._tasks)

    @overload
    def task(self, handler: _Task, /) -> _Task: ...

    @overload
    def task(self, /, *, subject: str | None = None) -> Callable[[_Task], _Task]: ...

    def task(
        self, handler: _Task | None = None, /, *, subject: str | None = None
    ) -> _Task | Callable[[_Task], _Task]:
        """Declare a task and optionally override the router's subject."""

        def declare(function: _Task) -> _Task:
            original = function
            if not isinstance(original, FunctionType):
                raise TypeError("NatsRouter requires Python task functions.")
            self._tasks.append((original, subject))
            return function

        if handler is None:
            return declare
        return declare(handler)
