from collections.abc import Sequence
from dataclasses import dataclass
from typing import Generic, Protocol, TypeVar

T_co = TypeVar("T_co", covariant=True)


@dataclass(frozen=True, slots=True)
class Result(Generic[T_co]):
    """Final return value or exception type and elapsed seconds."""

    value: T_co | None
    error: str | None
    execution_time: float


@dataclass(frozen=True, slots=True)
class Progress(Generic[T_co]):
    """Last explicitly reported state and optional metadata."""

    state: str
    meta: T_co | None = None


class ResultBackend(Protocol):
    async def set_result(self, message_id: str, result: Result[object]) -> None: ...

    async def get_result(self, message_id: str) -> Result[object] | None: ...

    async def get_results(
        self, message_ids: Sequence[str]
    ) -> list[Result[object] | None]: ...

    async def set_progress(
        self, message_id: str, progress: Progress[object]
    ) -> None: ...

    async def get_progress(self, message_id: str) -> Progress[object] | None: ...
