from taskiq import BrokerMessage

from ...._tools.capo import support_legacy_import
from .._binding import SQSBinding, retry_deduplication_id

try:
    with support_legacy_import():
        from taskiq_sqs import SQSBroker as _NativeBroker
        from taskiq_sqs.constants import SQS_QUEUE_LABEL
        from taskiq_sqs.types.queue import SQSQueue
except ModuleNotFoundError as error:
    if error.name != "taskiq_sqs":
        raise
    raise ModuleNotFoundError(
        "The Capo SQS broker requires papilio-tasks[taskiq-sqs].",
        name=error.name,
    ) from error

__all__ = ["SQSBroker", "SQSQueue"]


class SQSBroker(_NativeBroker, SQSBinding):
    """Native Capo broker with queue registration for modular SQS routing."""

    queue_label = SQS_QUEUE_LABEL
    _closed = True

    @property
    def queue_names(self) -> tuple[str, ...]:
        return tuple(self._queues_by_name)

    async def kick(self, message: BrokerMessage) -> None:
        publication = self._publication_message(message)
        await super().kick(publication)

    async def _build_kick_kwargs(
        self, message: BrokerMessage, queue: SQSQueue, queue_url: str
    ) -> dict[str, object]:
        kwargs: dict[str, object] = await super()._build_kick_kwargs(
            message, queue, queue_url
        )
        fifo_name = queue["name"].endswith(".fifo")
        if queue.get("is_fifo", fifo_name):
            deduplication_id = retry_deduplication_id(message)
            if deduplication_id is not None:
                kwargs["message_deduplication_id"] = deduplication_id
        return kwargs

    async def startup(self) -> None:
        self._closed = False
        try:
            await super().startup()
        except BaseException:
            await self.shutdown()
            raise

    async def shutdown(self) -> None:
        if self._closed:
            return
        self._closed = True
        if hasattr(self, "_sqs_client"):
            try:
                await super().shutdown()
            except BaseException:
                await self._sqs_client.__aexit__(None, None, None)
                raise
