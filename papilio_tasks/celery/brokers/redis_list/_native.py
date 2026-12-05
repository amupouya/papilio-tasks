from importlib.util import find_spec

try:
    from celery import Celery

    if find_spec("redis") is None:
        raise ModuleNotFoundError("No module named 'redis'", name="redis")
except ModuleNotFoundError as error:
    if error.name not in {"celery", "redis"}:
        raise
    raise ModuleNotFoundError(
        "The Celery Redis List integration requires papilio-tasks[celery-redis-list].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
