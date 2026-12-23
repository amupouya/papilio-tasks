from types import TracebackType

from aio_pika import IncomingMessage
from aio_pika.exceptions import AMQPException
from faststream import BaseMiddleware
from faststream.context import ContextRepo
from faststream.exceptions import IgnoredException
from faststream.rabbit import RabbitPublishCommand

from ..._message import retry_pending
from .retry import RabbitRetryQueue


class RetryFailures:
    def __init__(self, errors: tuple[type[Exception], ...]) -> None:
        self._errors = errors

    def __call__(
        self, message: IncomingMessage | None, /, *, context: ContextRepo
    ) -> BaseMiddleware[RabbitPublishCommand, IncomingMessage | None]:
        return _RejectForRetry(message, context=context, errors=self._errors)


class _RejectForRetry(BaseMiddleware[RabbitPublishCommand, IncomingMessage | None]):
    def __init__(
        self,
        message: IncomingMessage | None,
        /,
        *,
        context: ContextRepo,
        errors: tuple[type[Exception], ...],
    ) -> None:
        super().__init__(message, context=context)
        self._errors = errors

    async def after_processed(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: TracebackType | None = None,
    ) -> bool:
        message = self.msg
        if (
            isinstance(exc_val, self._errors)
            and not isinstance(exc_val, IgnoredException)
            and message is not None
            and not message.locked
        ):
            try:
                # RabbitMQ 4.3+ counts reject-with-requeue toward the delivery limit.
                await message.reject(requeue=True)
            except (AMQPException, OSError) as error:
                exc_val.add_note(f"RabbitMQ could not requeue this delivery: {error}")
        return False


@retry_pending.register
def _rabbit_retry(
    raw: IncomingMessage, context: ContextRepo, error: Exception, nack: bool
) -> bool:
    queue = context.resolve("handler_.queue")
    if not isinstance(queue, RabbitRetryQueue) or not isinstance(error, queue.retry_on):
        return nack
    retries = queue.arguments["x-delivery-limit"]
    count = raw.headers.get("x-delivery-count", 0)
    return isinstance(count, int) and isinstance(retries, int) and count < retries
