from collections.abc import AsyncIterator
from datetime import UTC, datetime
from logging import getLogger
from typing import cast

try:
    from taskiq import ScheduledTask
    from taskiq_redis import ListRedisScheduleSource as _ListSource
    from taskiq_redis import RedisClusterScheduleSource as _ClusterSource
    from taskiq_redis import RedisScheduleSource, RedisSentinelScheduleSource
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "Redis schedule sources require the Taskiq Redis adapter. "
        "Install papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error

_logger = getLogger(__name__)


class ListRedisScheduleSource(_ListSource):
    """Recover overdue native schedules and close the owned Redis connections."""

    def _parse_time_key(self, key: str) -> datetime | None:
        prefix = f"{self._prefix}:time:"
        if not key.startswith(prefix):
            return None

        # A Redis namespace may contain colons of its own.
        timestamp = key.removeprefix(prefix)
        try:
            return datetime.strptime(timestamp, "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)
        except ValueError:
            _logger.debug("Failed to parse Redis schedule time key %s", key)
            return None

    async def shutdown(self) -> None:
        try:
            await super().shutdown()
        finally:
            # taskiq-redis 1.2.4 keeps its internally created pool open.
            await self._connection_pool.disconnect()


class RedisClusterScheduleSource(_ClusterSource):
    """Read native Taskiq schedule records in bounded batches across slots."""

    async def get_schedules(self) -> list[ScheduledTask]:
        schedules: list[ScheduledTask] = []
        batch_size = 50
        keys = cast(
            "AsyncIterator[bytes | str]",
            self.redis.scan_iter(  # pyright: ignore[reportUnknownMemberType]
                match=f"{self.prefix}:*", count=batch_size
            ),
        )
        batch: list[bytes | str] = []
        async for key in keys:
            batch.append(key)
            if len(batch) == batch_size:
                schedules.extend(await self._read_batch(batch))
                batch.clear()
        if batch:
            schedules.extend(await self._read_batch(batch))
        return schedules

    async def _read_batch(self, keys: list[bytes | str]) -> list[ScheduledTask]:
        records: list[bytes | None] = await self.redis.mget_nonatomic(keys)
        # A writer can delete a schedule between SCAN and MGET.
        return [
            ScheduledTask.model_validate(self.serializer.loadb(record))
            for record in records
            if record is not None
        ]


__all__ = [
    "ListRedisScheduleSource",
    "RedisClusterScheduleSource",
    "RedisScheduleSource",
    "RedisSentinelScheduleSource",
]
