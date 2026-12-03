try:
    from nats.js import JetStreamContext
    from nats.js.api import ConsumerConfig, StreamConfig
    from nats.js.errors import NotFoundError
    from taskiq import AsyncBroker, BrokerMessage
    from taskiq_nats import (
        NatsBroker,
        PullBasedJetStreamBroker,
        PushBasedJetStreamBroker,
    )
    from taskiq_nats.broker import BaseJetStreamBroker
except ModuleNotFoundError as error:
    if error.name not in {"nats", "taskiq", "taskiq_nats"}:
        raise
    raise ModuleNotFoundError(
        "The NATS broker requires the Taskiq NATS adapter. "
        "Install papilio-tasks[taskiq-nats].",
        name=error.name,
    ) from error

__all__ = [
    "AsyncBroker",
    "BaseJetStreamBroker",
    "BrokerMessage",
    "ConsumerConfig",
    "JetStreamContext",
    "NatsBroker",
    "NotFoundError",
    "PullBasedJetStreamBroker",
    "PushBasedJetStreamBroker",
    "StreamConfig",
]
