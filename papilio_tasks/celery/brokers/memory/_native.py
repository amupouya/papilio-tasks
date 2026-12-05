try:
    from celery import Celery
except ModuleNotFoundError as error:
    if error.name != "celery":
        raise
    raise ModuleNotFoundError(
        "The Celery in-memory integration requires papilio-tasks[celery-memory].",
        name=error.name,
    ) from error

__all__ = ["Celery"]
