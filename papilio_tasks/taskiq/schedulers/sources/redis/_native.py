try:
    from taskiq_redis import ListRedisScheduleSource as _ListSource
    from taskiq_redis import RedisScheduleSource
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "Redis schedule sources require the Taskiq Redis adapter. "
        "Install papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error


class ListRedisScheduleSource(_ListSource):
    """Release the native list source's Redis connection pool at shutdown."""

    async def shutdown(self) -> None:
        try:
            await super().shutdown()
        finally:
            # taskiq-redis 1.2.4 keeps its internally created pool open.
            await self._connection_pool.disconnect()


__all__ = ["ListRedisScheduleSource", "RedisScheduleSource"]
