try:
    from taskiq_redis import RedisStreamBroker, RedisStreamClusterBroker
    from taskiq_redis import RedisStreamSentinelBroker as NativeSentinelBroker
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "The Redis broker requires the Taskiq Redis adapter. "
        "Install papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error

__all__ = ["NativeSentinelBroker", "RedisStreamBroker", "RedisStreamClusterBroker"]
