from collections.abc import Awaitable, Callable
from typing import Any, Generic, ParamSpec, Protocol, TypeVar, overload

try:
    from dramatiq import Actor, Broker, actor
except ModuleNotFoundError as error:
    if error.name != "dramatiq":
        raise
    raise ModuleNotFoundError(
        "Install papilio-tasks[dramatiq] to use Dramatiq actor declarations.",
        name=error.name,
    ) from error

P = ParamSpec("P")
R = TypeVar("R")


class _Declaration(Generic[P, R]):
    def __init__(self, bind: Callable[[Broker], Actor[P, R]]) -> None:
        self._bind = bind

    def bind(self, broker: Broker, /) -> Actor[P, R]:
        """Register and return a native actor on the caller's broker."""
        return self._bind(broker)


class _Decorator(Protocol):
    @overload
    def __call__(self, handler: Callable[P, Awaitable[R]], /) -> _Declaration[P, R]: ...

    @overload
    def __call__(self, handler: Callable[P, R], /) -> _Declaration[P, R]: ...


class Actors:
    """Declare a feature's actors with a shared default queue."""

    def __init__(self, *, queue_name: str = "default") -> None:
        self._queue_name = queue_name
        self._bindings: list[Callable[[Broker], object]] = []

    def actor(
        self,
        *,
        actor_name: str | None = None,
        queue_name: str | None = None,
        priority: int = 0,
        actor_class: Callable[..., Actor[..., Any]] = Actor,
        **options: object,
    ) -> _Decorator:
        """Collect an actor declaration with native Dramatiq options."""
        queue = self._queue_name if queue_name is None else queue_name

        @overload
        def declare(handler: Callable[P, Awaitable[R]], /) -> _Declaration[P, R]: ...

        @overload
        def declare(handler: Callable[P, R], /) -> _Declaration[P, R]: ...

        def declare(handler: Callable[P, R], /) -> object:
            def bind(broker: Broker) -> Actor[P, R]:
                decorate = actor(
                    broker=broker,
                    queue_name=queue,
                    actor_name=actor_name,
                    priority=priority,
                    actor_class=actor_class,
                    **options,
                )
                return decorate(handler)

            self._bindings.append(bind)
            return _Declaration(bind)

        return declare


def register_actors(broker: Broker, /, *collections: Actors) -> None:
    """Register the selected features on the broker during startup."""
    for collection in collections:
        for bind in collection._bindings:  # pyright: ignore[reportPrivateUsage]
            bind(broker)
