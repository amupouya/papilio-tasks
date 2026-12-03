try:
    from taskiq_redis import (
        RedisAsyncClusterResultBackend,
        RedisAsyncResultBackend,
        RedisAsyncSentinelResultBackend,
    )
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "Redis result backends require papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error

__all__ = [
    "RedisAsyncClusterResultBackend",
    "RedisAsyncResultBackend",
    "RedisAsyncSentinelResultBackend",
]
