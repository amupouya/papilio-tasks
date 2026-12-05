from importlib.util import find_spec

try:
    from celery import Celery

    if find_spec("confluent_kafka") is None:
        raise ModuleNotFoundError(
            "No module named 'confluent_kafka'", name="confluent_kafka"
        )
except ModuleNotFoundError as error:
    if error.name not in {"celery", "confluent_kafka"}:
        raise
    raise ModuleNotFoundError(
        "The Celery Confluent integration requires papilio-tasks[celery-confluent].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
