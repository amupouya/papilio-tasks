from collections.abc import Sequence
from datetime import timedelta

from ..models import Progress, Result

try:
    from papilio_redis import Client
    from papilio_redis.store import JsonCodec, String
except ModuleNotFoundError as error:
    if error.name != "papilio_redis":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-results-redis] to store subscriber results.",
        name=error.name,
    ) from error


class RedisResultBackend:
    """Store JSON snapshots using an application-owned binary Redis client."""

    def __init__(
        self,
        client: Client[bytes],
        *,
        ttl: timedelta,
        namespace: str = "papilio:faststream",
    ) -> None:
        if ttl < timedelta(milliseconds=1):
            raise ValueError("Result TTL must be at least one millisecond.")
        self._ttl = ttl
        result_codec = JsonCodec(Result[object])
        progress_codec = JsonCodec(Progress[object])
        self._results = String(client, ns=f"{namespace}:result", codec=result_codec)
        self._progress = String(
            client, ns=f"{namespace}:progress", codec=progress_codec
        )

    async def set_result(self, message_id: str, result: Result[object]) -> None:
        """Keep the first terminal outcome if the broker redelivers the message."""
        await self._results.write(message_id, result, ttl=self._ttl, nx=True)

    async def get_result(self, message_id: str) -> Result[object] | None:
        result = await self._results.get(message_id)
        return result

    async def get_results(
        self, message_ids: Sequence[str]
    ) -> list[Result[object] | None]:
        results = await self._results.get_many(message_ids)
        return results

    async def set_progress(self, message_id: str, progress: Progress[object]) -> None:
        await self._progress.write(message_id, progress, ttl=self._ttl)

    async def get_progress(self, message_id: str) -> Progress[object] | None:
        progress = await self._progress.get(message_id)
        return progress
