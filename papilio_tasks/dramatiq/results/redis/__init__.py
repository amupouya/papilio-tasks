try:
    from dramatiq.results.backends.redis import RedisBackend
except ModuleNotFoundError as error:
    if error.name != "redis":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-redis] to store Dramatiq results in Redis.",
        name=error.name,
    ) from error

__all__ = ["RedisBackend"]
