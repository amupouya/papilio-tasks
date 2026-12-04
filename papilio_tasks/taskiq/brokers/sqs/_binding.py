from abc import abstractmethod
from typing import ClassVar
from uuid import NAMESPACE_URL, uuid5

try:
    from taskiq import AsyncBroker, BrokerMessage
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "The SQS broker requires Taskiq. Install papilio-tasks[taskiq-sqs] "
        "or papilio-tasks[taskiq-aio-sqs].",
        name=error.name,
    ) from error


def _retry_number(message: BrokerMessage) -> int | None:
    value: object = message.labels.get("_retries")
    if isinstance(value, str):
        try:
            value = int(value)
        except ValueError:
            return None
    return value if type(value) is int and value > 0 else None


def retry_deduplication_id(message: BrokerMessage) -> str | None:
    attempt = _retry_number(message)
    if attempt is None:
        return None
    name = f"papilio-taskiq/sqs/{message.task_id}/{attempt}"
    return uuid5(NAMESPACE_URL, name).hex


class SQSBinding(AsyncBroker):
    """Expose the queue configuration selected by a native SQS adapter."""

    queue_label: ClassVar[str]

    @property
    @abstractmethod
    def queue_names(self) -> tuple[str, ...]: ...

    def _publication_message(self, message: BrokerMessage) -> BrokerMessage:
        if not self.is_scheduler_process and _retry_number(message) is None:
            return message
        # A local batch can return before SQS accepts a retry or scheduled message.
        labels = {**message.labels, "skip_batching": "true"}
        return message.model_copy(update={"labels": labels})
