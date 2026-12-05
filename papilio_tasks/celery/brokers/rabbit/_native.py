try:
    from celery import Celery
    from kombu.entity import Exchange, Queue
except ModuleNotFoundError as error:
    if error.name not in {"celery", "kombu"}:
        raise
    raise ModuleNotFoundError(
        "The Celery RabbitMQ integration requires papilio-tasks[celery-rabbit].",
        name=error.name,
    ) from error

__all__ = ["Celery", "Exchange", "Queue"]
