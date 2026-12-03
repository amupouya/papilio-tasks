"""Send jobs and read their results."""

from typing import cast

from taskiq import AsyncBroker, AsyncResultBackend, AsyncTaskiqTask
from taskiq.kicker import AsyncKicker

from ..schemas.jobs import Job


class Jobs:
    """Use a configured broker; its caller owns startup and shutdown."""

    def __init__(self, broker: AsyncBroker) -> None:
        self._broker = broker

    async def enqueue[P, R](self, definition: Job[P, R], payload: P) -> str:
        """Submit to the configured broker and return its execution ID."""
        sender: AsyncKicker[[P], R] = AsyncKicker(
            definition.name, self._broker, {}, return_type=definition.result
        )
        handle = await sender.kiq(payload)
        return handle.task_id

    async def wait_result[P, R](
        self, definition: Job[P, R], job_id: str, *, timeout: float
    ) -> R:
        """Wait up to a positive timeout in seconds and raise worker errors."""
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        # One broker stores heterogeneous jobs. The declaration supplies the
        # result type to Taskiq when reconstructing this particular handle.
        backend = cast(AsyncResultBackend[R], self._broker.result_backend)
        handle = AsyncTaskiqTask(
            job_id, backend, return_type=definition.result
        )
        result = await handle.wait_result(timeout=timeout)
        result.raise_for_error()
        return result.return_value
