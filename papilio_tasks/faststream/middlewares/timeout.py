from asyncio import timeout
from collections.abc import Awaitable, Callable
from math import isfinite
from typing import TypeVar

from ._native import (
    BaseMiddleware,
    ContextRepo,
    PublishCommand,
    SourceType,
    StreamMessage,
)

_Result = TypeVar("_Result")


class TimeoutMiddleware:
    """Set a deadline in seconds for subscriber processing."""

    def __init__(self, seconds: float) -> None:
        if not isfinite(seconds) or seconds <= 0:
            raise ValueError("The subscriber timeout must be finite and positive.")
        self._seconds = seconds

    def __call__(
        self, message: object, /, *, context: ContextRepo
    ) -> BaseMiddleware[PublishCommand, object]:
        return _Timeout(message, context=context, seconds=self._seconds)


class _Timeout(BaseMiddleware[PublishCommand, object]):
    def __init__(
        self, message: object, /, *, context: ContextRepo, seconds: float
    ) -> None:
        super().__init__(message, context=context)
        self._seconds = seconds

    async def consume_scope(
        self,
        call_next: Callable[[StreamMessage[object]], Awaitable[_Result]],
        msg: StreamMessage[object],
    ) -> _Result:
        if msg.source_type is not SourceType.CONSUME:
            return await call_next(msg)
        async with timeout(self._seconds):
            return await call_next(msg)
