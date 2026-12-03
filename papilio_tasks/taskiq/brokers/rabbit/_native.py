try:
    from aio_pika import ExchangeType
    from taskiq_aio_pika import AioPikaBroker, Exchange, Queue, QueueType
except ModuleNotFoundError as error:
    if error.name not in {"aio_pika", "taskiq", "taskiq_aio_pika"}:
        raise
    raise ModuleNotFoundError(
        "The RabbitMQ broker requires the Taskiq aio-pika adapter. "
        "Install papilio-tasks[taskiq-rabbit].",
        name=error.name,
    ) from error

__all__ = ["AioPikaBroker", "Exchange", "ExchangeType", "Queue", "QueueType"]
