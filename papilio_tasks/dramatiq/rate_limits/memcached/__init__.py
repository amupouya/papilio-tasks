try:
    from dramatiq.rate_limits.backends.memcached import MemcachedBackend
except ModuleNotFoundError as error:
    if error.name != "pylibmc":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-memcached] to share Dramatiq rate limits with Memcached.",
        name=error.name,
    ) from error

__all__ = ["MemcachedBackend"]
