try:
    from taskiq_redis import ListQueueBroker, ListQueueClusterBroker
    from taskiq_redis import ListQueueSentinelBroker as NativeSentinelBroker
except ModuleNotFoundError as error:
    if error.name not in {"redis", "taskiq", "taskiq_redis"}:
        raise
    raise ModuleNotFoundError(
        "The Redis broker requires the Taskiq Redis adapter. "
        "Install papilio-tasks[taskiq-redis].",
        name=error.name,
    ) from error

__all__ = ["ListQueueBroker", "ListQueueClusterBroker", "NativeSentinelBroker"]
