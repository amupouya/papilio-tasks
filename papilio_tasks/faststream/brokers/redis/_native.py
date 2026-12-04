try:
    from faststream import AckPolicy
    from faststream.redis import ListSub, PubSub, RedisBroker, StreamSub
    from faststream.redis import RedisRouter as NativeRouter
    from faststream.types import SendableMessage
except ImportError as error:
    missing = error if isinstance(error, ModuleNotFoundError) else error.__cause__
    if not isinstance(missing, ModuleNotFoundError) or missing.name not in {
        "faststream",
        "redis",
    }:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-redis] to use FastStream with Redis.",
        name=missing.name,
    ) from error


__all__ = [
    "AckPolicy",
    "ListSub",
    "NativeRouter",
    "PubSub",
    "RedisBroker",
    "SendableMessage",
    "StreamSub",
]
