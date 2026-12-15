import json
from collections.abc import Callable
from typing import Unpack, cast

try:
    import asyncpg
    from taskiq import ScheduledTask
    from taskiq.exceptions import ScheduledTaskCancelledError
    from taskiq_pg.asyncpg import AsyncpgScheduleSource as _NativeSource
    from taskiq_pg.asyncpg.queries import CREATE_SCHEDULES_TABLE_QUERY
except ModuleNotFoundError as error:
    if error.name not in {"asyncpg", "taskiq", "taskiq_pg"}:
        raise
    raise ModuleNotFoundError(
        "The PostgreSQL schedule source requires papilio-tasks[taskiq-postgres-schedule].",
        name=error.name,
    ) from error

from ..._managed import ManagedScheduleSource, ScheduleConflictError, StoredSchedule
from .._payload import PAUSED_FIELD, park_trigger, restore_trigger
from ._options import PoolOptions

_RECORD_COLUMNS = "id, task_name, schedule, xmin::text AS revision"


def _quote_identifier(name: str) -> str:
    encoded = name.encode()
    if not name or "\0" in name or len(encoded) > 63:
        raise ValueError(f"Invalid PostgreSQL identifier {name!r}.")
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _record_from_row(row: asyncpg.Record) -> StoredSchedule:
    raw = cast("str | dict[str, object]", row["schedule"])
    if isinstance(raw, str):
        decoded = json.loads(raw)
        payload = cast("dict[str, object]", decoded)
    else:
        payload = raw
    fields = {**payload, "schedule_id": str(row["id"]), "task_name": row["task_name"]}
    paused = restore_trigger(fields)
    revision = cast(str, row["revision"])
    return StoredSchedule.from_record(fields, revision, paused=paused)


class AsyncpgScheduleSource(_NativeSource, ManagedScheduleSource):
    """Persist native Taskiq schedule records in PostgreSQL."""

    def __init__(
        self,
        dsn: str
        | Callable[[], str] = "postgresql://postgres:postgres@localhost:5432/postgres",
        table_name: str = "taskiq_schedules",
        *,
        pool: "asyncpg.Pool[asyncpg.Record] | None" = None,
        **connect_kwargs: Unpack[PoolOptions],
    ) -> None:
        parts = table_name.split(".")
        if len(parts) > 2:
            raise ValueError(
                "Use a PostgreSQL table name or a schema-qualified table name."
            )
        self._schema = parts[0] if len(parts) == 2 else None
        self._relation = parts[-1]
        quoted_table = ".".join(_quote_identifier(part) for part in parts)
        if pool is None:
            options = {"min_size": 0, "max_size": 5, **connect_kwargs}
            super().__init__(dsn, quoted_table, pool=None, **options)
        else:
            if connect_kwargs:
                raise TypeError(
                    "Pass connection options when creating the supplied pool."
                )
            super().__init__(dsn, quoted_table, pool=pool)

    async def startup(self) -> None:
        """Bind the schedule table and roll back owned connections on failure."""
        if self._owns_pool:
            self._database_pool = await asyncpg.create_pool(
                dsn=self.dsn, **self._connect_kwargs
            )

        try:
            async with self._database_pool.acquire() as connection:
                exists = await connection.fetchval(
                    "SELECT to_regclass($1) IS NOT NULL", self._table_name
                )
                if not exists:
                    async with connection.transaction():
                        await connection.execute(
                            "SELECT pg_advisory_xact_lock(hashtextextended("
                            "'papilio.taskiq.schedules:' || "
                            "coalesce($1::text, current_schema()::text) || '.' || $2, 0))",
                            self._schema,
                            self._relation,
                        )
                        query = CREATE_SCHEDULES_TABLE_QUERY.format(self._table_name)
                        await connection.execute(query)
        except BaseException:
            await self.shutdown()
            raise

    async def get_schedules(self) -> list[ScheduledTask]:
        """Read active schedules and their current row versions."""
        query = (
            f"SELECT {_RECORD_COLUMNS} FROM {self._table_name} "
            "WHERE (schedule -> $1::text) IS DISTINCT FROM 'true'::jsonb"
        )
        rows = await self._database_pool.fetch(query, PAUSED_FIELD)
        return [_record_from_row(row) for row in rows]

    async def read_schedule(self, schedule_id: str) -> StoredSchedule | None:
        query = f"SELECT {_RECORD_COLUMNS} FROM {self._table_name} WHERE id = $1"
        row = await self._database_pool.fetchrow(query, schedule_id)
        return _record_from_row(row) if row is not None else None

    async def write_schedule(
        self, task: ScheduledTask, *, revision: str | None = None, paused: bool = False
    ) -> StoredSchedule:
        encoded = task.model_dump_json(exclude={"schedule_id", "task_name"})
        if paused:
            decoded = json.loads(encoded)
            payload = cast("dict[str, object]", decoded)
            payload[PAUSED_FIELD] = True
            park_trigger(payload)
            encoded = json.dumps(payload)
        if revision is None:
            query = (
                f"INSERT INTO {self._table_name} (id, task_name, schedule) "
                "VALUES ($1, $2, $3::text::jsonb) "
                "ON CONFLICT (id) DO UPDATE SET task_name = EXCLUDED.task_name, "
                "schedule = EXCLUDED.schedule, updated_at = NOW() RETURNING xmin::text"
            )
            version = await self._database_pool.fetchval(
                query, task.schedule_id, task.task_name, encoded
            )
        else:
            query = (
                f"UPDATE {self._table_name} SET task_name = $2, "
                "schedule = $3::text::jsonb, updated_at = NOW() "
                "WHERE id = $1 AND xmin = $4::text::xid RETURNING xmin::text"
            )
            version = await self._database_pool.fetchval(
                query, task.schedule_id, task.task_name, encoded, revision
            )
        if version is None:
            raise ScheduleConflictError(f"Schedule {task.schedule_id!r} changed.")
        mapping = dict(task)
        typed_version = cast(str, version)
        return StoredSchedule.from_record(mapping, typed_version, paused=paused)

    async def remove_schedule(self, schedule_id: str, revision: str) -> None:
        if not await self._delete_version(schedule_id, revision):
            raise ScheduleConflictError(f"Schedule {schedule_id!r} changed.")

    async def _delete_version(self, schedule_id: str, revision: str) -> bool:
        query = (
            f"DELETE FROM {self._table_name} WHERE id = $1 AND xmin = $2::text::xid "
            "RETURNING 1"
        )
        return await self._database_pool.fetchval(query, schedule_id, revision) == 1

    async def pre_send(self, task: ScheduledTask) -> None:
        if isinstance(task, StoredSchedule):
            query = (
                f"SELECT EXISTS (SELECT 1 FROM {self._table_name} "
                "WHERE id = $1 AND xmin = $2::text::xid)"
            )
            valid = not task.paused and await self._database_pool.fetchval(
                query, task.schedule_id, task.revision
            )
            if not valid:
                raise ScheduledTaskCancelledError

    async def post_send(self, task: ScheduledTask) -> None:
        if task.time is None:
            return
        if isinstance(task, StoredSchedule):
            await self._delete_version(task.schedule_id, task.revision)
        else:
            await self.delete_schedule(task.schedule_id)
