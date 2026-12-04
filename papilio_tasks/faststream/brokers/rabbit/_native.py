try:
    from faststream import AckPolicy
    from faststream.rabbit import (
        Channel,
        RabbitBroker,
        RabbitExchange,
        RabbitMessage,
        RabbitQueue,
    )
    from faststream.rabbit import RabbitRouter as NativeRouter
    from faststream.rabbit.types import AioPikaSendableMessage
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "aio_pika",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-rabbit] to use FastStream with RabbitMQ.",
        name=missing.name,
    ) from error

__all__ = [
    "AckPolicy",
    "AioPikaSendableMessage",
    "Channel",
    "NativeRouter",
    "RabbitBroker",
    "RabbitExchange",
    "RabbitMessage",
    "RabbitQueue",
]
