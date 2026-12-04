from collections.abc import Awaitable, Callable
from logging import WARNING, Logger, getLogger
from math import isfinite
from time import perf_counter
from typing import TypeVar

from ._native import (
    BaseMiddleware,
    ContextRepo,
    PublishCommand,
    SourceType,
    StreamMessage,
)

_Result = TypeVar("_Result")


class SlowMessageMiddleware:
    """Log subscriber attempts that reach a duration threshold in seconds."""

    def __init__(self, seconds: float, *, logger: Logger | None = None) -> None:
        if not isfinite(seconds) or seconds <= 0:
            raise ValueError("The slow message threshold must be finite and positive.")
        self._seconds = seconds
        self._logger = getLogger(__name__) if logger is None else logger

    def __call__(
        self, message: object, /, *, context: ContextRepo
    ) -> BaseMiddleware[PublishCommand, object]:
        return _SlowMessage(
            message, context=context, seconds=self._seconds, logger=self._logger
        )


class _SlowMessage(BaseMiddleware[PublishCommand, object]):
    def __init__(
        self,
        message: object,
        /,
        *,
        context: ContextRepo,
        seconds: float,
        logger: Logger,
    ) -> None:
        super().__init__(message, context=context)
        self._seconds = seconds
        self._logger = logger

    async def consume_scope(
        self,
        call_next: Callable[[StreamMessage[object]], Awaitable[_Result]],
        msg: StreamMessage[object],
    ) -> _Result:
        logger = self._logger
        if msg.source_type is not SourceType.CONSUME or not logger.isEnabledFor(
            WARNING
        ):
            return await call_next(msg)

        started = perf_counter()
        try:
            return await call_next(msg)
        finally:
            duration = perf_counter() - started
            if duration >= self._seconds:
                message_id = msg.message_id
                logger.warning(
                    "Slow message processing (%.3f s, message_id=%r)",
                    duration,
                    message_id,
                    extra={"message_id": message_id, "duration_seconds": duration},
                )
