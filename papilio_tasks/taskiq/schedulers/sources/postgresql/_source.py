import json
from collections.abc import Callable
from typing import Self, cast

try:
    import asyncpg
    from pydantic import PrivateAttr
    from taskiq import ScheduledTask
    from taskiq_pg.asyncpg import AsyncpgScheduleSource as _NativeSource
    from taskiq_pg.asyncpg.queries import CREATE_SCHEDULES_TABLE_QUERY
except ModuleNotFoundError as error:
    if error.name not in {"asyncpg", "taskiq", "taskiq_pg"}:
        raise
    raise ModuleNotFoundError(
        "The PostgreSQL schedule source requires papilio-tasks[taskiq-postgres-schedule].",
        name=error.name,
    ) from error


def _quote_identifier(name: str) -> str:
    if not name or "\0" in name or len(name.encode()) > 63:
        raise ValueError(f"Invalid PostgreSQL identifier {name!r}.")
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


class _StoredSchedule(ScheduledTask):
    _revision: str = PrivateAttr()

    @classmethod
    def from_row(cls, row: asyncpg.Record) -> Self:
        raw = cast("str | dict[str, object]", row["schedule"])
        payload = (
            cast("dict[str, object]", json.loads(raw)) if isinstance(raw, str) else raw
        )
        fields = {
            **payload,
            "schedule_id": str(row["id"]),
            "task_name": row["task_name"],
        }
        schedule = cls.model_validate(fields)
        schedule._revision = cast(str, row["revision"])
        return schedule

    @property
    def revision(self) -> str:
        return self._revision


class AsyncpgScheduleSource(_NativeSource):
    """Persist native Taskiq schedule records in PostgreSQL."""

    def __init__(
        self,
        dsn: str
        | Callable[[], str] = "postgresql://postgres:postgres@localhost:5432/postgres",
        table_name: str = "taskiq_schedules",
        *,
        pool: "asyncpg.Pool[asyncpg.Record] | None" = None,
        **connect_kwargs: object,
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
        """Read stored task data and the row version used for dispatch cleanup."""
        query = f"SELECT id, task_name, schedule, xmin::text AS revision FROM {self._table_name}"
        async with self._database_pool.acquire() as connection:
            rows = await connection.fetch(query)
        return [_StoredSchedule.from_row(row) for row in rows]

    async def post_send(self, task: ScheduledTask) -> None:
        if not isinstance(task, _StoredSchedule):
            await super().post_send(task)
            return
        if task.time is not None:
            query = (
                f"DELETE FROM {self._table_name} WHERE id = $1 AND xmin = $2::text::xid"
            )
            await self._database_pool.execute(query, task.schedule_id, task.revision)
