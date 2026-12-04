from asyncio import timeout
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from re import ASCII, fullmatch
from typing import Literal, Protocol, TypeVar, cast
from uuid import UUID

try:
    from taskiq import AsyncResultBackend, TaskiqResult
    from taskiq.abc.serializer import TaskiqSerializer
    from taskiq.serializers import PickleSerializer
    from taskiq_ydb.exceptions import ResultIsMissingError
    from ydb import PrimitiveType, TypedValue
    from ydb.aio.driver import DriverConfig
    from ydb.aio.query import QuerySessionPool
    from ydb.retries import RetrySettings

    from ..._tools.ydb import open_query_pool
except ModuleNotFoundError as error:
    if error.name not in {"taskiq", "taskiq_ydb", "ydb"}:
        raise
    raise ModuleNotFoundError(
        "YDB result storage requires papilio-tasks[taskiq-ydb].", name=error.name
    ) from error

_Result = TypeVar("_Result")
_KeyType = Literal[PrimitiveType.UUID, PrimitiveType.Utf8]
_READ_RETRIES = RetrySettings(max_retries=3, idempotent=True)
_WRITE_RETRIES = RetrySettings(max_retries=3)


class _ResultSet(Protocol):
    @property
    def rows(self) -> Sequence[Mapping[str, object]]: ...


class YdbResultBackend(AsyncResultBackend[_Result]):
    """Store native Taskiq result records in YDB."""

    def __init__(
        self,
        driver_config: DriverConfig,
        table_name: str = "taskiq_results",
        table_primary_key_type: _KeyType = PrimitiveType.UUID,
        serializer: TaskiqSerializer | None = None,
        pool_size: int = 5,
        connection_timeout: float = 5,
        *,
        declare: bool = True,
        query_timeout: float = 10,
    ) -> None:
        if fullmatch(r"/?[\w.-]+(?:/[\w.-]+)*", table_name, flags=ASCII) is None:
            raise ValueError(f"Invalid YDB result table path {table_name!r}.")
        if table_primary_key_type not in (PrimitiveType.UUID, PrimitiveType.Utf8):
            raise ValueError("The YDB result table key type must be UUID or Utf8.")
        if pool_size < 1:
            raise ValueError("The YDB result pool size must be positive.")
        self._config = driver_config
        self._table = f"`{table_name}`"
        self._key_type = table_primary_key_type
        self._serializer = serializer if serializer is not None else PickleSerializer()
        self._pool_size = pool_size
        self._connection_timeout = connection_timeout
        self._declare = declare
        self._query_timeout = query_timeout
        self._resources: AsyncExitStack | None = None
        self._pool: QuerySessionPool | None = None

    async def startup(self) -> None:
        if self._resources is not None:
            raise RuntimeError("The YDB result backend is already running.")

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
                    f"task_id {self._key_type}, result String, PRIMARY KEY (task_id))"
                )
            else:
                query = f"SELECT task_id, result FROM {self._table} LIMIT 0"
            async with timeout(self._connection_timeout):
                await pool.execute_with_retries(query, retry_settings=_READ_RETRIES)  # pyright: ignore[reportUnknownMemberType]
            self._pool = pool
            self._resources = stack.pop_all()

    async def shutdown(self) -> None:
        resources = self._resources
        self._pool = None
        self._resources = None
        if resources is not None:
            await resources.aclose()

    def _key(self, task_id: str) -> TypedValue:
        key = UUID(task_id) if self._key_type == PrimitiveType.UUID else task_id
        return TypedValue(key, self._key_type)

    async def _execute(
        self, query: str, parameters: dict[str, TypedValue], retries: RetrySettings
    ) -> Sequence[_ResultSet]:
        pool = self._pool
        if pool is None:
            raise RuntimeError("The YDB result backend requires an active startup.")
        async with timeout(self._query_timeout):
            results = await pool.execute_with_retries(  # pyright: ignore[reportUnknownMemberType]
                query, parameters, retry_settings=retries
            )
        return cast("Sequence[_ResultSet]", results)

    async def set_result(self, task_id: str, result: TaskiqResult[_Result]) -> None:
        query = (
            f"DECLARE $id AS {self._key_type}; DECLARE $result AS String; "
            f"UPSERT INTO {self._table} (task_id, result) VALUES ($id, $result);"
        )
        payload = self._serializer.dumpb(result)
        parameters = {
            "$id": self._key(task_id),
            "$result": TypedValue(payload, PrimitiveType.String),
        }
        await self._execute(query, parameters, _WRITE_RETRIES)

    async def is_result_ready(self, task_id: str) -> bool:
        query = (
            f"DECLARE $id AS {self._key_type}; "
            f"SELECT task_id FROM {self._table} WHERE task_id = $id AND result IS NOT NULL;"
        )
        results = await self._execute(query, {"$id": self._key(task_id)}, _READ_RETRIES)
        return bool(results[0].rows)

    async def get_result(
        self, task_id: str, with_logs: bool = False
    ) -> TaskiqResult[_Result]:
        query = (
            f"DECLARE $id AS {self._key_type}; "
            f"SELECT result FROM {self._table} WHERE task_id = $id AND result IS NOT NULL;"
        )
        results = await self._execute(query, {"$id": self._key(task_id)}, _READ_RETRIES)
        rows = results[0].rows
        if not rows:
            raise ResultIsMissingError(f"No result found for task {task_id} in YDB")
        payload = rows[0]["result"]
        if not isinstance(payload, bytes):
            raise TypeError("YDB result records must contain bytes.")
        result: TaskiqResult[_Result] = self._serializer.loadb(payload)
        if not with_logs:
            result.log = None
        return result
