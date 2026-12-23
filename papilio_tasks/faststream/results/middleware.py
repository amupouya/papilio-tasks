from collections.abc import Awaitable, Callable
from time import perf_counter
from typing import Annotated, TypeVar

from faststream import (
    AckPolicy,
    BaseMiddleware,
    Context,
    PublishCommand,
    SourceType,
    StreamMessage,
)
from faststream.context import ContextRepo
from faststream.exceptions import IgnoredException, NackMessage, RejectMessage
from faststream.message import AckStatus
from faststream.response import ensure_response

from .._message import RESULT_HEADER, retry_pending
from .models import Progress, Result, ResultBackend

T = TypeVar("T")


class _Progress:
    def __init__(self, backend: ResultBackend, message_id: str | None) -> None:
        self._backend = backend
        self._id = message_id

    async def set_progress(self, state: str, meta: object = None) -> None:
        if self._id is not None:
            progress = Progress(state, meta)
            await self._backend.set_progress(self._id, progress)


ProgressTracker = Annotated[_Progress, Context("papilio_progress")]


class ResultMiddleware:
    """Record only messages sent with a result ID. The application owns the backend."""

    def __init__(self, backend: ResultBackend) -> None:
        self._backend = backend

    def __call__(
        self, message: object, /, *, context: ContextRepo
    ) -> BaseMiddleware[PublishCommand, object]:
        return _Delivery(message, context=context, backend=self._backend)


class _Delivery(BaseMiddleware[PublishCommand, object]):
    def __init__(
        self, message: object, *, context: ContextRepo, backend: ResultBackend
    ) -> None:
        super().__init__(message, context=context)
        self._backend = backend

    async def _failure(
        self,
        msg: StreamMessage[object],
        error: Exception,
        message_id: str,
        elapsed: float,
    ) -> None:
        handler = self.context.get_local("handler_")
        policy = handler.ack_policy if handler is not None else None
        nack = (
            msg.committed is AckStatus.NACKED
            or isinstance(error, NackMessage)
            or policy in (AckPolicy.NACK_ON_ERROR, AckPolicy.MANUAL)
        )
        terminal = isinstance(error, RejectMessage) or msg.committed in (
            AckStatus.ACKED,
            AckStatus.REJECTED,
        )
        if not terminal and retry_pending(msg.raw_message, self.context, error, nack):
            progress = Progress[object]("retry")
            await self._backend.set_progress(message_id, progress)
        else:
            failure = Result[object](None, type(error).__name__, elapsed)
            await self._backend.set_result(message_id, failure)

    async def consume_scope(
        self,
        call_next: Callable[[StreamMessage[object]], Awaitable[T]],
        msg: StreamMessage[object],
    ) -> T:
        if msg.source_type is not SourceType.CONSUME:
            return await call_next(msg)
        message_id: str | None = msg.headers.get(RESULT_HEADER)
        if msg.batch_headers:
            # A batch handler has one return value for several independent messages.
            message_id = None
        tracker = _Progress(self._backend, message_id)
        with self.context.scope("papilio_progress", tracker):
            if not message_id:
                return await call_next(msg)
            started = perf_counter()
            try:
                value = await call_next(msg)
            except Exception as error:
                if isinstance(error, IgnoredException) and not isinstance(
                    error, (NackMessage, RejectMessage)
                ):
                    raise
                elapsed = perf_counter() - started
                await self._failure(msg, error, message_id, elapsed)
                raise

            elapsed = perf_counter() - started
            if msg.committed is AckStatus.NACKED:
                outcome = NackMessage()
                await self._failure(msg, outcome, message_id, elapsed)
            elif msg.committed is AckStatus.REJECTED:
                outcome = RejectMessage()
                await self._failure(msg, outcome, message_id, elapsed)
            else:
                response = ensure_response(value)
                result = Result[object](response.body, None, elapsed)
                await self._backend.set_result(message_id, result)
            return value
