try:
    from faststream import AckPolicy
    from faststream.rabbit import Channel, RabbitBroker, RabbitExchange, RabbitQueue
    from faststream.rabbit.types import AioPikaSendableMessage
except ModuleNotFoundError as error:
    if error.name not in {"faststream", "aio_pika"}:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-rabbit] to use FastStream with RabbitMQ.",
        name=error.name,
    ) from error

__all__ = [
    "AckPolicy",
    "AioPikaSendableMessage",
    "Channel",
    "RabbitBroker",
    "RabbitExchange",
    "RabbitQueue",
]
