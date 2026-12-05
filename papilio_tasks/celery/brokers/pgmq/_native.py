from importlib.util import find_spec

try:
    from celery import Celery
    from kombu.entity import Exchange, Queue

    if find_spec("pgmq") is None:
        raise ModuleNotFoundError("No module named 'pgmq'", name="pgmq")
except ModuleNotFoundError as error:
    if error.name not in {"celery", "kombu", "pgmq"}:
        raise
    raise ModuleNotFoundError(
        "The Celery PGMQ integration requires papilio-tasks[celery-pgmq].",
        name=error.name,
    ) from error

__all__ = ["Celery", "Exchange", "Queue"]
