from abc import abstractmethod
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import cast

try:
    from redis.asyncio import Redis, RedisCluster
    from taskiq import ScheduledTask
    from taskiq.abc.serializer import TaskiqSerializer
    from taskiq.exceptions import ScheduledTaskCancelledError
    from taskiq_redis import RedisClusterScheduleSource as _ClusterSource
    from taskiq_redis import RedisScheduleSource as _StandaloneSource
    from taskiq_redis import RedisSentinelScheduleSource as _SentinelSource
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "Redis schedule sources require the Taskiq Redis adapter. "
        "Install papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error

from ..._managed import ManagedScheduleSource, ScheduleConflictError, StoredSchedule
from ._records import KeyScanner, new_record, parked_payload, read_record

__all__ = [
    "RedisClusterScheduleSource",
    "RedisScheduleSource",
    "RedisSentinelScheduleSource",
]

_COMPARE_AND_WRITE = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return 0
end
if ARGV[2] == 'delete' then
    return redis.call('DEL', KEYS[1])
end
redis.call('SET', KEYS[1], ARGV[3])
return 1
"""


class _KeyScheduleSource(ManagedScheduleSource):
    prefix: str
    serializer: TaskiqSerializer
    buffer_size: int = 50

    @abstractmethod
    def _connection(self) -> AbstractAsyncContextManager[Redis | RedisCluster]:
        """Use the deployment's existing connection lifecycle."""

    def _key(self, schedule_id: str) -> str:
        return f"{self.prefix}:{schedule_id}"

    def _decode(self, redis: Redis | RedisCluster, raw: bytes | str) -> StoredSchedule:
        if isinstance(raw, str):
            encoder = (
                redis.get_encoder()
                if isinstance(redis, RedisCluster)
                else redis.connection_pool.get_encoder()
            )
            encode = cast("Callable[[str], bytes]", encoder.encode)  # pyright: ignore[reportUnknownMemberType]
            raw = encode(raw)
        return read_record(self.serializer, raw)

    async def _read_primary(
        self, redis: Redis | RedisCluster, key: str
    ) -> bytes | str | None:
        if isinstance(redis, RedisCluster):
            # GETEX routes to the primary and preserves the TTL without options.
            return await redis.getex(key)
        return await redis.get(key)

    async def read_schedule(self, schedule_id: str) -> StoredSchedule | None:
        async with self._connection() as redis:
            cache_key = self._key(schedule_id)
            raw = await self._read_primary(redis, cache_key)
            return self._decode(redis, raw) if raw is not None else None

    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> StoredSchedule:
        record = new_record(task, paused=paused)
        payload = parked_payload(record)
        encoded = self.serializer.dumpb(payload)
        if revision is None:
            async with self._connection() as redis:
                cache_key = self._key(task.schedule_id)
                await redis.set(cache_key, encoded)
        else:
            await self._change(task.schedule_id, revision, encoded)
        return record

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        await self.write_schedule(schedule)

    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        await self._change(schedule_id, revision, None)

    async def _change(
        self, schedule_id: str, revision: str, replacement: bytes | None
    ) -> None:
        key = self._key(schedule_id)
        async with self._connection() as redis:
            raw = await self._read_primary(redis, key)
            if raw is not None and self._decode(redis, raw).revision == revision:
                command = redis.eval(  # pyright: ignore[reportUnknownMemberType]
                    _COMPARE_AND_WRITE,
                    1,
                    key,
                    raw,
                    "delete" if replacement is None else "write",
                    replacement or b"",
                )
                if await cast("Awaitable[int]", command):
                    return
        raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.")

    async def get_schedules(self) -> list[ScheduledTask]:
        schedules: list[ScheduledTask] = []
        async with self._connection() as redis:
            scanner = cast(KeyScanner, redis)
            keys = scanner.scan_iter(match=f"{self.prefix}:*", count=self.buffer_size)
            batch: list[bytes | str] = []
            async for key in keys:
                batch.append(key)
                if len(batch) >= self.buffer_size:
                    records = await self._read_batch(redis, batch)
                    schedules.extend(records)
                    batch.clear()
            if batch:
                records = await self._read_batch(redis, batch)
                schedules.extend(records)
        return schedules

    async def _read_batch(
        self, redis: Redis | RedisCluster, keys: list[bytes | str]
    ) -> list[ScheduledTask]:
        records = (
            await redis.mget_nonatomic(keys)
            if isinstance(redis, RedisCluster)
            else await redis.mget(keys)
        )
        schedules: list[ScheduledTask] = []
        for raw in records:
            if raw is not None:
                record = self._decode(redis, raw)
                if not record.paused:
                    schedules.append(record)
        return schedules

    async def pre_send(self, task: ScheduledTask) -> None:
        if isinstance(task, StoredSchedule):
            current = await self.read_schedule(task.schedule_id)
            if current is None or current.paused or current.revision != task.revision:
                raise ScheduledTaskCancelledError

    async def post_send(self, task: ScheduledTask) -> None:
        if task.time is None:
            return
        if not isinstance(task, StoredSchedule):
            await self.delete_schedule(task.schedule_id)
            return
        try:
            await self.remove_schedule(task.schedule_id, task.revision)
        except ScheduleConflictError:
            # A concurrent write superseded the dispatched revision.
            pass


class RedisClusterScheduleSource(_KeyScheduleSource, _ClusterSource):
    """Manage native Taskiq records in Redis Cluster slots."""

    @asynccontextmanager
    async def _connection(self) -> AsyncGenerator[RedisCluster, None]:
        yield self.redis


class RedisSentinelScheduleSource(_KeyScheduleSource, _SentinelSource):
    """Manage native Taskiq records on the Sentinel-discovered primary."""

    def _connection(self) -> AbstractAsyncContextManager[Redis]:
        return self._acquire_master_conn()


class RedisScheduleSource(_KeyScheduleSource, _StandaloneSource):
    """Manage existing standalone Taskiq key-based records."""

    def _connection(self) -> AbstractAsyncContextManager[Redis]:
        return Redis(connection_pool=self.connection_pool)
