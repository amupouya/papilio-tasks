try:
    from dramatiq.results.backends.memcached import MemcachedBackend
except ModuleNotFoundError as error:
    if error.name != "pylibmc":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq-memcached] to store Dramatiq results in Memcached.",
        name=error.name,
    ) from error

__all__ = ["MemcachedBackend"]
