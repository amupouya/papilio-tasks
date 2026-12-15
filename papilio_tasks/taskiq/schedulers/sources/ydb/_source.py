from asyncio import timeout
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AsyncExitStack
from re import ASCII, fullmatch
from typing import Protocol, cast
from uuid import UUID

try:
    from taskiq import ScheduledTask
    from taskiq.exceptions import ScheduledTaskCancelledError
    from ydb import PrimitiveType, TypedValue
    from ydb.aio.driver import DriverConfig
    from ydb.aio.query import QuerySession, QuerySessionPool
    from ydb.retries import RetrySettings

    from ...._tools.ydb import open_query_pool
except ModuleNotFoundError as error:
    if error.name not in {"pydantic", "taskiq", "taskiq_ydb", "ydb"}:
        raise
    raise ModuleNotFoundError(
        "The YDB schedule source requires papilio-tasks[taskiq-ydb].",
        name=error.name,
    ) from error

from ..._managed import ManagedScheduleSource, ScheduleConflictError
from ._records import ScheduleRecord

_READ_RETRIES = RetrySettings(max_retries=3, idempotent=True)
_DECLARE_ID = "DECLARE $id AS Uuid; "


class _ResultSet(Protocol):
    @property
    def rows(self) -> Sequence[Mapping[str, object]]: ...


def _schedule_key(schedule_id: str) -> TypedValue:
    identifier = UUID(schedule_id)
    return TypedValue(identifier, PrimitiveType.UUID)


def _schedule_payload(row: Mapping[str, object]) -> bytes:
    payload = row["schedule"]
    if not isinstance(payload, bytes):
        raise TypeError("YDB schedule records must contain bytes.")
    return payload


class YdbScheduleSource(ManagedScheduleSource):
    """Persist native UUID-keyed Taskiq schedule records in YDB."""

    def __init__(
        self,
        driver_config: DriverConfig,
        table_name: str = "taskiq_schedules",
        pool_size: int = 5,
        connection_timeout: float = 5,
        *,
        declare: bool = True,
    ) -> None:
        if fullmatch(r"/?[\w.-]+(?:/[\w.-]+)*", table_name, flags=ASCII) is None:
            raise ValueError(f"Invalid YDB schedule table path {table_name!r}.")
        if pool_size < 1:
            raise ValueError("The YDB schedule pool size must be positive.")
        self._config = driver_config
        self._table = f"`{table_name}`"
        self._pool_size = pool_size
        self._connection_timeout = connection_timeout
        self._declare = declare
        self._resources: AsyncExitStack | None = None
        self._pool: QuerySessionPool | None = None

    async def startup(self) -> None:
        """Connect and bind the schedule table without modifying stored rows."""
        if self._resources is not None:
            raise RuntimeError("The YDB schedule source is already running.")

        async with AsyncExitStack() as stack:
            pool_scope = open_query_pool(
                self._config,
                pool_size=self._pool_size,
                connection_timeout=self._connection_timeout,
            )
            pool = await stack.enter_async_context(pool_scope)
            if self._declare:
                query = (
                    f"CREATE TABLE IF NOT EXISTS {self._table} ("
                    "id Uuid, task_name Utf8, schedule String, PRIMARY KEY (id))"
                )
            else:
                query = f"SELECT id, task_name, schedule FROM {self._table} LIMIT 0"
            async with timeout(self._connection_timeout):
                await pool.execute_with_retries(query, retry_settings=_READ_RETRIES)  # pyright: ignore[reportUnknownMemberType]
            self._pool = pool
            self._resources = stack.pop_all()

    async def shutdown(self) -> None:
        """Close the query sessions and driver owned by this source."""
        resources = self._resources
        self._pool = None
        self._resources = None
        if resources is not None:
            await resources.aclose()

    def _active_pool(self) -> QuerySessionPool:
        pool = self._pool
        if pool is None:
            raise RuntimeError("The YDB schedule source requires an active startup.")
        return pool

    async def get_schedules(self) -> list[ScheduledTask]:
        pool = self._active_pool()
        schedules: list[ScheduledTask] = await pool.retry_operation_async(  # pyright: ignore[reportUnknownMemberType]
            self._read_schedules, _READ_RETRIES
        )
        return schedules

    async def _read_schedules(self, session: QuerySession) -> list[ScheduledTask]:
        query = f"SELECT schedule FROM {self._table}"
        stream = await session.execute(query)  # pyright: ignore[reportUnknownMemberType]
        schedules: list[ScheduledTask] = []
        async with stream:
            results = cast("AsyncIterator[_ResultSet]", stream)
            async for result in results:
                for row in result.rows:
                    payload = _schedule_payload(row)
                    record = ScheduleRecord.from_payload(payload)
                    if not record.paused:
                        schedules.append(record)
        return schedules

    async def read_schedule(self, schedule_id: str) -> ScheduleRecord | None:
        payload = await self._read_payload(schedule_id)
        return ScheduleRecord.from_payload(payload) if payload is not None else None

    async def _read_payload(self, schedule_id: str) -> bytes | None:
        query = f"{_DECLARE_ID}SELECT schedule FROM {self._table} WHERE id = $id;"
        pool = self._active_pool()
        parameters = {"$id": _schedule_key(schedule_id)}
        results = await pool.execute_with_retries(query, parameters, _READ_RETRIES)  # pyright: ignore[reportUnknownMemberType]
        for result in cast("list[_ResultSet]", results):
            for row in result.rows:
                return _schedule_payload(row)
        return None

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        await self.write_schedule(schedule)

    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> ScheduleRecord:
        record = ScheduleRecord.from_task(task, paused=paused)
        declaration = (
            f"{_DECLARE_ID}DECLARE $task_name AS Utf8; DECLARE $schedule AS String; "
        )
        pool = self._active_pool()
        parameters: dict[str, object] = {
            "$id": _schedule_key(task.schedule_id),
            "$task_name": task.task_name,
            "$schedule": record.payload,
        }
        if revision is None:
            query = (
                f"{declaration}UPSERT INTO {self._table} (id, task_name, schedule) "
                "VALUES ($id, $task_name, $schedule);"
            )
            await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]
        else:
            current = await self._require_revision(task.schedule_id, revision)
            query = (
                f"{declaration}DECLARE $expected AS String; "
                f"UPDATE {self._table} SET task_name = $task_name, schedule = $schedule "
                "WHERE id = $id AND schedule = $expected RETURNING id;"
            )
            parameters["$expected"] = current.payload
            if not await self._changed(query, parameters):
                raise ScheduleConflictError(f"Schedule {task.schedule_id!r} changed.")
        return record

    async def delete_schedule(self, schedule_id: str) -> None:
        query = f"{_DECLARE_ID}DELETE FROM {self._table} WHERE id = $id;"
        pool = self._active_pool()
        parameters = {"$id": _schedule_key(schedule_id)}
        await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]

    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        current = await self._require_revision(schedule_id, revision)
        if not await self._delete_version(schedule_id, current.payload):
            raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.")

    async def _require_revision(
        self, schedule_id: str, revision: str
    ) -> ScheduleRecord:
        current = await self.read_schedule(schedule_id)
        if current is None or current.revision != revision:
            raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.")
        return current

    async def _delete_version(self, schedule_id: str, payload: bytes) -> bool:
        query = (
            f"{_DECLARE_ID}DECLARE $expected AS String; "
            f"DELETE FROM {self._table} WHERE id = $id AND schedule = $expected RETURNING id;"
        )
        parameters: dict[str, object] = {
            "$id": _schedule_key(schedule_id),
            "$expected": payload,
        }
        return await self._changed(query, parameters)

    async def _changed(self, query: str, parameters: dict[str, object]) -> bool:
        pool = self._active_pool()
        results = await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]
        return any(result.rows for result in cast("list[_ResultSet]", results))

    async def pre_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, ScheduleRecord):
            return
        if task.paused or await self._read_payload(task.schedule_id) != task.payload:
            raise ScheduledTaskCancelledError

    async def post_send(self, task: ScheduledTask) -> None:
        if task.time is None:
            return
        if isinstance(task, ScheduleRecord):
            await self._delete_version(task.schedule_id, task.payload)
        else:
            await self.delete_schedule(task.schedule_id)
