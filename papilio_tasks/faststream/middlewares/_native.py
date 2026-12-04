try:
    from faststream import (
        AckPolicy,
        BaseMiddleware,
        ExceptionMiddleware,
        PublishCommand,
        SourceType,
        StreamMessage,
    )
    from faststream.context import ContextRepo
except ModuleNotFoundError as error:
    if error.name != "faststream":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream] to use FastStream middleware.",
        name=error.name,
    ) from error

__all__ = [
    "AckPolicy",
    "BaseMiddleware",
    "ContextRepo",
    "ExceptionMiddleware",
    "PublishCommand",
    "SourceType",
    "StreamMessage",
]
