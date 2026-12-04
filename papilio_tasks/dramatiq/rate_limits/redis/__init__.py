try:
    from dramatiq.rate_limits.backends.redis import RedisBackend
except ModuleNotFoundError as error:
    if error.name != "redis":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-redis] to share Dramatiq rate limits with Redis.",
        name=error.name,
    ) from error

__all__ = ["RedisBackend"]
