try:
    from faststream import AckPolicy, BaseMiddleware, ExceptionMiddleware
except ModuleNotFoundError as error:
    if error.name != "faststream":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream] to use FastStream middleware.",
        name=error.name,
    ) from error

__all__ = ["AckPolicy", "BaseMiddleware", "ExceptionMiddleware"]
