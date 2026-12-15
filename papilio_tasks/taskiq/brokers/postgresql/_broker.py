from asyncio import gather
from logging import getLogger

try:
    from taskiq_postgresql import PostgresqlBroker as NativeBroker
    from taskiq_postgresql.utils import get_db_driver
except ModuleNotFoundError as error:
    if error.name not in {"taskiq", "taskiq_postgresql", "asyncpg"}:
        raise
    raise ModuleNotFoundError(
        "The PostgreSQL broker requires papilio-tasks[taskiq-postgresql].",
        name=error.name,
    ) from error

_logger = getLogger(__name__)


class PostgresqlBroker(NativeBroker):
    """Native PostgreSQL broker with bounded asyncpg pools and startup cleanup."""

    _active = False

    async def startup(self) -> None:
        driver = get_db_driver("asyncpg")
        if isinstance(self.driver, driver):
            # 0.5.0 stores pool_kwargs on the broker. Forward them only to the
            # query pool, since the separate LISTEN socket uses asyncpg.connect.
            options: dict[str, object] = {"min_size": 0, "max_size": 5}
            options.update(self.driver.connection_kwargs)
            options.update(self.pool_kwargs)
            self.driver.connection_kwargs = options

        self._active = True
        try:
            await super().startup()
        except BaseException:
            try:
                await self.shutdown()
            except Exception:
                _logger.exception("PostgreSQL broker cleanup after failed startup")
            raise

    async def shutdown(self) -> None:
        if not self._active:
            return

        self._active = False
        try:
            await super().shutdown()
        except BaseException:
            # Native shutdown runs Taskiq hooks before it releases the database.
            shutdown = self.driver.on_shutdown()
            listener_shutdown = self.listen_driver.on_shutdown()
            await gather(shutdown, listener_shutdown, return_exceptions=True)
            raise
