import asyncio
from collections.abc import Sequence

from .models import Progress, Result, ResultBackend


class ResultReader:
    """Read stored outcomes without opening a broker connection."""

    def __init__(self, backend: ResultBackend) -> None:
        self._backend = backend

    async def get_result(self, message_id: str) -> Result[object] | None:
        result = await self._backend.get_result(message_id)
        return result

    async def get_results(
        self, message_ids: Sequence[str]
    ) -> list[Result[object] | None]:
        """Preserve input order and duplicates, with None for each missing ID."""
        results = await self._backend.get_results(message_ids)
        return results

    async def get_progress(self, message_id: str) -> Progress[object] | None:
        progress = await self._backend.get_progress(message_id)
        return progress

    async def wait_result(
        self, message_id: str, *, timeout: float, check_interval: float = 0.2
    ) -> Result[object]:
        """Poll for at most timeout seconds, propagating cancellation and TimeoutError."""
        if check_interval <= 0:
            raise ValueError("The polling interval must be positive.")
        async with asyncio.timeout(timeout):
            result = await self._backend.get_result(message_id)
            while result is None:
                await asyncio.sleep(check_interval)
                result = await self._backend.get_result(message_id)
            return result
