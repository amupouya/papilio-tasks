from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from taskiq_ydb.exceptions import DatabaseConnectionError
from ydb.aio.driver import Driver, DriverConfig
from ydb.aio.query import QuerySessionPool
from ydb.issues import ConnectionLost


@asynccontextmanager
async def open_query_pool(
    config: DriverConfig, *, pool_size: int, connection_timeout: float
) -> AsyncGenerator[QuerySessionPool, None]:
    """Own a YDB driver and its query sessions for one runtime scope."""
    driver = Driver(driver_config=config)
    try:
        try:
            await driver.wait(fail_fast=True, timeout=connection_timeout)
        except (ConnectionLost, TimeoutError) as error:
            raise DatabaseConnectionError("Could not connect to YDB.") from error
        pool = QuerySessionPool(driver, size=pool_size)
        try:
            yield pool
        finally:
            await pool.stop()
    finally:
        await driver.stop()
