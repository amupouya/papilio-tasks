from collections.abc import Awaitable
from datetime import UTC, datetime
from typing import cast

try:
    from redis.asyncio import Redis
    from redis.utils import str_if_bytes
    from taskiq import ScheduledTask
    from taskiq.exceptions import ScheduledTaskCancelledError
    from taskiq_redis import ListRedisScheduleSource as _ListSource
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "Redis schedule sources require papilio-tasks[taskiq-redis].", name=error.name
    ) from error

from ..._managed import ManagedScheduleSource, ScheduleConflictError, StoredSchedule
from ._records import KeyScanner, new_record, read_record, record_payload

_CHANGE_SCHEDULE = """
local expected = ARGV[2]
if ARGV[1] == 'missing' then
    expected = false
end
if redis.call('GET', KEYS[1]) ~= expected then
    return 0
end

local old_index, new_index = KEYS[2], KEYS[3]
local schedule_id = ARGV[5]
for _, key in ipairs({old_index, new_index}) do
    if key ~= '' then
        local kind = redis.call('TYPE', key).ok
        if kind ~= 'list' and kind ~= 'none' then
            return redis.error_reply('WRONGTYPE schedule index must be a list')
        end
    end
end

if new_index ~= '' and not redis.call('LPOS', new_index, schedule_id) then
    redis.call('RPUSH', new_index, schedule_id)
end
if ARGV[3] == 'delete' then
    redis.call('DEL', KEYS[1])
else
    redis.call('SET', KEYS[1], ARGV[4])
end
if old_index ~= '' and old_index ~= new_index then
    redis.call('LREM', old_index, 0, schedule_id)
end
return 1
"""


class ListRedisScheduleSource(_ListSource, ManagedScheduleSource):
    """Manage native Taskiq records and their dispatch indexes on standalone Redis."""

    def _parse_time_key(self, key: str) -> datetime | None:
        prefix = f"{self._prefix}:time:"
        if not key.startswith(prefix):
            return None
        try:
            text = key.removeprefix(prefix)
            return datetime.strptime(text, "%Y-%m-%dT%H:%M").replace(tzinfo=UTC)
        except ValueError:
            return None

    def _index_key(self, task: StoredSchedule) -> str:
        if task.paused:
            return ""
        if task.cron is not None:
            return self._get_cron_key()
        if task.time is not None:
            return self._get_time_key(task.time)
        return self._get_interval_key()

    def _decode(self, encoded: bytes | str) -> StoredSchedule:
        if isinstance(encoded, str):
            encoded = encoded.encode(self._connection_pool.get_encoder().encoding)
        return read_record(self._serializer, encoded)

    async def read_schedule(self, schedule_id: str) -> StoredSchedule | None:
        async with Redis(connection_pool=self._connection_pool) as redis:
            data_key = self._get_data_key(schedule_id)
            encoded = await redis.get(data_key)
        return self._decode(encoded) if encoded is not None else None

    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> StoredSchedule:
        record = new_record(task, paused=paused)
        payload = record_payload(record)
        encoded = self._serializer.dumpb(payload)
        index_key = self._index_key(record)
        await self._change(task.schedule_id, revision, encoded, index_key)
        return record

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        await self.write_schedule(schedule)

    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        await self._change(schedule_id, revision, None, "")

    async def delete_schedule(self, schedule_id: str) -> None:
        await self._change(schedule_id, None, None, "")

    async def _change(
        self,
        schedule_id: str,
        revision: str | None,
        replacement: bytes | None,
        new_index: str,
    ) -> None:
        key = self._get_data_key(schedule_id)
        async with Redis(connection_pool=self._connection_pool) as redis:
            for _ in range(3):
                encoded = await redis.get(key)
                current = self._decode(encoded) if encoded is not None else None
                if revision is not None and (
                    current is None or current.revision != revision
                ):
                    break
                if current is None and replacement is None:
                    return
                old_index = self._index_key(current) if current is not None else ""
                command = redis.eval(  # pyright: ignore[reportUnknownMemberType]
                    _CHANGE_SCHEDULE,
                    3,
                    key,
                    old_index,
                    new_index,
                    "missing" if encoded is None else "present",
                    encoded or b"",
                    "delete" if replacement is None else "write",
                    replacement or b"",
                    schedule_id,
                )
                if await cast("Awaitable[int]", command):
                    return
                if revision is not None:
                    break
        raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.")

    async def _dispatch_indexes(self, redis: Redis) -> list[str]:
        now = datetime.now(UTC).replace(second=0, microsecond=0)
        indexes = [self._get_cron_key(), self._get_interval_key()]
        if self._skip_past_schedules:
            return [*indexes, self._get_time_key(now)]

        scanner = cast(KeyScanner, redis)
        keys = scanner.scan_iter(match=f"{self._prefix}:time:*")
        async for value in keys:
            key = str_if_bytes(value)
            minute = self._parse_time_key(key)
            if minute is not None and minute < now:
                indexes.append(key)
        time_key = self._get_time_key(now)
        indexes.append(time_key)
        return indexes

    async def get_schedules(self) -> list[ScheduledTask]:
        candidates: dict[str, set[str]] = {}
        schedules: list[ScheduledTask] = []
        async with Redis(connection_pool=self._connection_pool) as redis:
            indexes = await self._dispatch_indexes(redis)
            size = self._buffer_size
            indexes_count = len(indexes)
            for offset in range(0, indexes_count, size):
                batch = indexes[offset : offset + size]
                async with redis.pipeline(transaction=False) as pipeline:
                    for index in batch:
                        pipeline.lrange(index, 0, -1)  # pyright: ignore[reportUnknownMemberType]
                    result: object = await pipeline.execute()
                    entries = cast("list[list[bytes | str]]", result)
                for index, ids in zip(batch, entries, strict=True):
                    for schedule_id in ids:
                        name = str_if_bytes(schedule_id)
                        indexes_for_id: set[str] = set()
                        candidates.setdefault(name, indexes_for_id).add(index)

            ids = list(candidates)
            ids_count = len(ids)
            for offset in range(0, ids_count, size):
                batch_ids = ids[offset : offset + size]
                keys = [self._get_data_key(value) for value in batch_ids]
                records = await redis.mget(keys)
                for value, encoded in zip(batch_ids, records, strict=True):
                    if encoded is not None:
                        task = self._decode(encoded)
                        if self._index_key(task) in candidates[value]:
                            schedules.append(task)
        return schedules

    async def pre_send(self, task: ScheduledTask) -> None:
        if isinstance(task, StoredSchedule):
            current = await self.read_schedule(task.schedule_id)
            if current is None or current.paused or current.revision != task.revision:
                raise ScheduledTaskCancelledError

    async def post_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, StoredSchedule):
            await super().post_send(task)
            return
        if task.time is not None:
            try:
                await self.remove_schedule(task.schedule_id, task.revision)
            except ScheduleConflictError:
                # The record changed after this dispatch was admitted.
                pass

    async def shutdown(self) -> None:
        try:
            await super().shutdown()
        finally:
            # taskiq-redis 1.2.4 keeps its internally created pool open.
            await self._connection_pool.disconnect()
