from contextlib import AsyncExitStack
from typing import Self, cast

from taskiq import BrokerMessage

from .._binding import SQSBinding, retry_deduplication_id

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

    async def kick(self, message: BrokerMessage) -> None:
        publication = self._publication_message(message)
        await super().kick(publication)

    async def build_kick_kwargs(
        self,
        message: BrokerMessage,
        queue: SQSQueue | None = None,
        queue_url: str | None = None,
    ) -> dict[str, object]:
        native = await super().build_kick_kwargs(message, queue, queue_url)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
        kwargs = cast("dict[str, object]", native)
        resolved_queue = queue or self._default_queue
        if resolved_queue.is_fifo:
            deduplication_id = retry_deduplication_id(message)
            if deduplication_id is not None:
                kwargs["MessageDeduplicationId"] = deduplication_id
        return kwargs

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
