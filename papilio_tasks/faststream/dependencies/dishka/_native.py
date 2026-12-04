try:
    from dishka import AsyncContainer, make_async_container
    from dishka_faststream import FastStreamProvider, FromDishka, setup_dishka
    from faststream import FastStream
    from faststream.asgi import AsgiFastStream
except ModuleNotFoundError as error:
    if error.name not in {"dishka", "dishka_faststream", "faststream"}:
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[faststream-dishka] to inject subscriber dependencies.",
        name=error.name,
    ) from error

__all__ = [
    "AsgiFastStream",
    "AsyncContainer",
    "FastStream",
    "FastStreamProvider",
    "FromDishka",
    "make_async_container",
    "setup_dishka",
]
