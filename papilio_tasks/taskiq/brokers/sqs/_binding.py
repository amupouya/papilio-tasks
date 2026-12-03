from abc import abstractmethod
from typing import ClassVar

try:
    from taskiq import AsyncBroker
except ModuleNotFoundError as error:
    if error.name != "taskiq":
        raise
    raise ModuleNotFoundError(
        "The SQS broker requires Taskiq. Install papilio-tasks[taskiq-sqs] "
        "or papilio-tasks[taskiq-aio-sqs].",
        name=error.name,
    ) from error


class SQSBinding(AsyncBroker):
    """Expose the queue configuration selected by a native SQS adapter."""

    queue_label: ClassVar[str]

    @property
    @abstractmethod
    def queue_names(self) -> tuple[str, ...]: ...
