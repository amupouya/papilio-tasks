from importlib.util import find_spec

try:
    from celery import Celery

    if find_spec("kazoo") is None:
        raise ModuleNotFoundError("No module named 'kazoo'", name="kazoo")
except ModuleNotFoundError as error:
    if error.name not in {"celery", "kazoo"}:
        raise
    raise ModuleNotFoundError(
        "The Celery ZooKeeper integration requires papilio-tasks[celery-zookeeper].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
