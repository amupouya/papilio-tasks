from collections.abc import Callable
from dataclasses import dataclass
from typing import Generic, ParamSpec, Protocol, TypeVar

from .._native import Broker, Message, pipeline
from ..routers import Actor

P = ParamSpec("P")
StartP = ParamSpec("StartP")
R_co = TypeVar("R_co", covariant=True)
T = TypeVar("T")
Input_contra = TypeVar("Input_contra", contravariant=True)


class _Step(Protocol[Input_contra, R_co]):
    def message(self, value: Input_contra, /) -> Message[R_co]: ...

    def message_with_options(self) -> Message[R_co]: ...


@dataclass(frozen=True)
class Pipeline(Generic[P, R_co]):
    """A reusable actor sequence with the starting actor's signature."""

    _first: Callable[P, Message[object]]
    _rest: tuple[Callable[[], Message[object]], ...]

    @staticmethod
    def start(actor: Actor[StartP, T], /) -> "Pipeline[StartP, T]":
        """Start a sequence with an actor whose arguments start each run."""
        return Pipeline(actor.message, ())

    def then(self, actor: _Step[R_co, T], /) -> "Pipeline[P, T]":
        """Append an actor that receives the preceding actor's return value."""
        steps = (*self._rest, actor.message_with_options)
        return Pipeline(self._first, steps)

    def build(self, broker: Broker, /, *args: P.args, **kwargs: P.kwargs) -> pipeline:
        """Compose fresh native messages for a specific broker and invocation."""
        first = self._first(*args, **kwargs)
        return pipeline(
            [first, *(make_message() for make_message in self._rest)], broker=broker
        )
