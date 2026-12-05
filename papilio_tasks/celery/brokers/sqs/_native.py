from importlib.util import find_spec

try:
    from celery import Celery

    if find_spec("boto3") is None:
        raise ModuleNotFoundError("No module named 'boto3'", name="boto3")
except ModuleNotFoundError as error:
    if error.name not in {"celery", "boto3"}:
        raise
    raise ModuleNotFoundError(
        "The Celery SQS integration requires papilio-tasks[celery-sqs].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
