from logging import getLogger
from typing import TypeVar

try:
    from taskiq_postgresql import PostgresqlResultBackend as _NativeBackend
    from taskiq_postgresql.utils import get_db_driver
except ModuleNotFoundError as error:
    if error.name not in {"taskiq", "taskiq_postgresql", "asyncpg"}:
        raise
    raise ModuleNotFoundError(
        "PostgreSQL result storage requires papilio-tasks[taskiq-postgresql].",
        name=error.name,
    ) from error

_Result = TypeVar("_Result")
_logger = getLogger(__name__)


class PostgresqlResultBackend(_NativeBackend[_Result]):
    """Native PostgreSQL result storage with bounded asyncpg pools."""

    async def startup(self) -> None:
        driver = get_db_driver("asyncpg")
        if isinstance(self.driver, driver):
            options = self.driver.connection_kwargs
            options.setdefault("min_size", 0)
            options.setdefault("max_size", 5)

        try:
            await super().startup()
        except BaseException:
            try:
                await self.shutdown()
            except Exception:
                _logger.exception(
                    "PostgreSQL result backend cleanup after failed startup"
                )
            raise
