"""Submit named work through a caller-owned Taskiq broker."""

from collections.abc import Mapping
from dataclasses import dataclass

from taskiq import AsyncBroker
from taskiq.kicker import AsyncKicker


@dataclass(frozen=True)
class Job[**P, R]:
    """A stable wire name and result type, independent of any worker."""

    name: str
    result: type[R]

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("A job needs a nonempty name")

    def sender(
        self,
        broker: AsyncBroker,
        *,
        execution_id: str | None = None,
        labels: Mapping[str, str | int | float] | None = None,
    ) -> AsyncKicker[P, R]:
        """Prepare a fresh native sender with options for one submission."""
        metadata = dict(labels or {})
        sender: AsyncKicker[P, R] = AsyncKicker(
            self.name, broker, metadata, return_type=self.result
        )
        sender.with_task_id(execution_id)
        return sender

    async def enqueue(
        self, broker: AsyncBroker, /, *args: P.args, **kwargs: P.kwargs
    ) -> str:
        """Submit through the broker and return the execution ID."""
        sender = self.sender(broker)
        handle = await sender.kiq(*args, **kwargs)
        return handle.task_id
