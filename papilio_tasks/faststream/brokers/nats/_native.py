try:
    from faststream import AckPolicy
    from faststream.nats import (
        ConsumerConfig,
        JStream,
        NatsBroker,
        NatsMessage,
        PubAck,
        PullSub,
    )
    from faststream.nats import NatsRouter as NativeRouter
    from faststream.types import SendableMessage
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "nats",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-nats] to use FastStream with NATS.",
        name=missing.name,
    ) from error

__all__ = [
    "AckPolicy",
    "ConsumerConfig",
    "JStream",
    "NativeRouter",
    "NatsBroker",
    "NatsMessage",
    "PubAck",
    "PullSub",
    "SendableMessage",
]
