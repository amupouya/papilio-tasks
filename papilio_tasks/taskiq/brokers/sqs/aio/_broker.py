from contextlib import AsyncExitStack
from typing import Self

from .._binding import SQSBinding

try:
    from taskiq_aio_sqs import SQSBroker as _NativeBroker
    from taskiq_aio_sqs import SQSQueue
except ModuleNotFoundError as error:
    if error.name != "taskiq_aio_sqs":
        raise
    raise ModuleNotFoundError(
        "The aiobotocore SQS broker requires papilio-tasks[taskiq-aio-sqs].",
        name=error.name,
    ) from error


class SQSBroker(_NativeBroker, SQSBinding):
    """Native aiobotocore broker with cleanup for both opened SDK clients."""

    queue_label = "queue"
    _closed = True
    _clients_closed = True

    @property
    def queue_names(self) -> tuple[str, ...]:
        return tuple(self._queues)

    def with_queues(self, *queues: SQSQueue) -> Self:
        super().with_queues(*queues)
        return self

    def with_default_queue(self, queue: SQSQueue) -> Self:
        super().with_default_queue(queue)
        return self

    async def startup(self) -> None:
        self._closed = False
        self._clients_closed = False
        try:
            await super().startup()
        except BaseException:
            await self.shutdown()
            raise

    async def _close_client(self) -> None:
        if self._clients_closed:
            return
        self._clients_closed = True
        async with AsyncExitStack() as stack:
            if hasattr(self, "_sqs_client"):
                stack.push_async_exit(self._client_context_creator)
            if hasattr(self, "_s3_client"):
                stack.push_async_exit(self._s3_client_context_creator)

    async def shutdown(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await super().shutdown()
        finally:
            await self._close_client()
