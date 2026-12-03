from asyncio import timeout
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import AsyncExitStack
from re import ASCII, fullmatch
from typing import Protocol, Self, cast
from uuid import UUID

try:
    from pydantic import PrivateAttr
    from taskiq import ScheduledTask, ScheduleSource
    from taskiq.serializers import PickleSerializer
    from taskiq_ydb.exceptions import DatabaseConnectionError
    from ydb import PrimitiveType, TypedValue
    from ydb.aio.driver import Driver, DriverConfig
    from ydb.aio.query import QuerySession, QuerySessionPool
    from ydb.issues import ConnectionLost
    from ydb.retries import RetrySettings
except ModuleNotFoundError as error:
    if error.name not in {"pydantic", "taskiq", "taskiq_ydb", "ydb"}:
        raise
    raise ModuleNotFoundError(
        "The YDB schedule source requires papilio-tasks[taskiq-ydb].",
        name=error.name,
    ) from error

_READ_RETRIES = RetrySettings(max_retries=3, idempotent=True)


class _ResultSet(Protocol):
    @property
    def rows(self) -> Iterable[Mapping[str, object]]: ...


class _StoredSchedule(ScheduledTask):
    _payload: bytes = PrivateAttr()

    @classmethod
    def from_record(cls, task: ScheduledTask, payload: bytes) -> Self:
        schedule = cls.model_validate(task, from_attributes=True)
        schedule._payload = payload
        return schedule

    @property
    def payload(self) -> bytes:
        return self._payload


class YdbScheduleSource(ScheduleSource):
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
        self._serializer = PickleSerializer()

    async def startup(self) -> None:
        """Connect and bind the schedule table without modifying stored rows."""
        if self._resources is not None:
            raise RuntimeError("The YDB schedule source is already running.")

        async with AsyncExitStack() as stack:
            driver = Driver(driver_config=self._config)
            stack.push_async_callback(driver.stop)
            try:
                await driver.wait(fail_fast=True, timeout=self._connection_timeout)
            except (ConnectionLost, TimeoutError) as error:
                raise DatabaseConnectionError("Could not connect to YDB.") from error
            pool = QuerySessionPool(driver, size=self._pool_size)
            stack.push_async_callback(pool.stop)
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
                    payload = row["schedule"]
                    if not isinstance(payload, bytes):
                        raise TypeError("YDB schedule records must contain bytes.")
                    task = self._serializer.loadb(payload)
                    if not isinstance(task, ScheduledTask):
                        raise TypeError(
                            "YDB schedule records must contain a ScheduledTask."
                        )
                    schedules.append(_StoredSchedule.from_record(task, payload))
        return schedules

    async def add_schedule(self, schedule: ScheduledTask) -> None:
        if isinstance(schedule, _StoredSchedule):
            schedule = ScheduledTask.model_validate(schedule.model_dump())
        query = (
            "DECLARE $id AS Uuid; DECLARE $task_name AS Utf8; DECLARE $schedule AS String; "
            f"UPSERT INTO {self._table} (id, task_name, schedule) "
            "VALUES ($id, $task_name, $schedule);"
        )
        pool = self._active_pool()
        payload = self._serializer.dumpb(schedule)
        parameters = {
            "$id": TypedValue(UUID(schedule.schedule_id), PrimitiveType.UUID),
            "$task_name": schedule.task_name,
            "$schedule": payload,
        }
        await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]

    async def delete_schedule(self, schedule_id: str) -> None:
        query = f"DECLARE $id AS Uuid; DELETE FROM {self._table} WHERE id = $id;"
        pool = self._active_pool()
        parameters = {"$id": TypedValue(UUID(schedule_id), PrimitiveType.UUID)}
        await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]

    async def post_send(self, task: ScheduledTask) -> None:
        if task.time is None:
            return
        if not isinstance(task, _StoredSchedule):
            await self.delete_schedule(task.schedule_id)
            return
        query = (
            "DECLARE $id AS Uuid; DECLARE $schedule AS String; "
            f"DELETE FROM {self._table} WHERE id = $id AND schedule = $schedule;"
        )
        pool = self._active_pool()
        parameters = {
            "$id": TypedValue(UUID(task.schedule_id), PrimitiveType.UUID),
            "$schedule": task.payload,
        }
        await pool.execute_with_retries(query, parameters)  # pyright: ignore[reportUnknownMemberType]
