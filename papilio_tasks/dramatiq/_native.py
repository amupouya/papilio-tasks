try:
    from dramatiq import Actor, Broker, Message, Retry, actor, group, pipeline
    from dramatiq.brokers.stub import StubBroker
except ModuleNotFoundError as error:
    if error.name != "dramatiq":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq] to use Dramatiq.", name=error.name
    ) from error

__all__ = [
    "Actor",
    "Broker",
    "Message",
    "Retry",
    "StubBroker",
    "actor",
    "group",
    "pipeline",
]
