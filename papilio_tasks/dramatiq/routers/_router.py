from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from typing import Any, Generic, ParamSpec, Protocol, TypeVar, overload

from .._native import Actor as NativeActor
from .._native import Broker, Message, actor

P = ParamSpec("P")
R_co = TypeVar("R_co", covariant=True)


@dataclass(frozen=True)
class Actor(Generic[P, R_co]):
    """An actor's address and message signature, independent of a broker."""

    actor_name: str
    queue_name: str

    def message(self, *args: P.args, **kwargs: P.kwargs) -> Message[R_co]:
        """Build a native Dramatiq message with fresh identity."""
        return self.message_with_options(args=args, kwargs=kwargs)

    def message_with_options(
        self,
        *,
        args: tuple[object, ...] = (),
        kwargs: dict[str, object] | None = None,
        **options: object,
    ) -> Message[R_co]:
        """Build a message with native per-message options and callback names."""
        return Message(
            queue_name=self.queue_name,
            actor_name=self.actor_name,
            args=args,
            kwargs={} if kwargs is None else kwargs,
            options=options,
        )


R = TypeVar("R")


class _ActorDecorator(Protocol):
    @overload
    def __call__(self, handler: Callable[P, Awaitable[R]], /) -> Actor[P, R]: ...

    @overload
    def __call__(self, handler: Callable[P, R], /) -> Actor[P, R]: ...


class ActorRouter:
    """Collect a feature's actor declarations for registration at startup."""

    def __init__(self, *, queue_name: str = "default") -> None:
        self._queue_name = queue_name
        self._actors: dict[str, Callable[[Broker], None]] = {}

    def actor(
        self,
        *,
        actor_name: str | None = None,
        queue_name: str | None = None,
        priority: int = 0,
        actor_class: Callable[..., NativeActor[..., Any]] = NativeActor,
        **options: object,
    ) -> _ActorDecorator:
        """Declare a sync or async actor with native Dramatiq options."""
        queue = self._queue_name if queue_name is None else queue_name

        @overload
        def declare(handler: Callable[P, Awaitable[R]], /) -> Actor[P, R]: ...

        @overload
        def declare(handler: Callable[P, R], /) -> Actor[P, R]: ...

        def declare(
            handler: Callable[P, R] | Callable[P, Awaitable[R]], /
        ) -> Actor[P, R]:
            name = actor_name or handler.__name__
            if name in self._actors:
                raise ValueError(f"An actor named {name!r} is already registered.")

            def register(broker: Broker) -> None:
                native = actor(
                    broker=broker,
                    actor_name=name,
                    queue_name=queue,
                    priority=priority,
                    actor_class=actor_class,
                    **options,
                )
                native(handler)

            self._actors[name] = register
            return Actor(actor_name=name, queue_name=queue)

        return declare

    def include_router(self, router: "ActorRouter") -> None:
        """Include a snapshot of a child router's actors and queue settings."""
        self._check_names(router._actors)
        self._actors.update(router._actors)

    def register(self, broker: Broker) -> None:
        """Bind declarations to an existing native or Papilio Dramatiq broker."""
        existing_names = broker.get_declared_actors()
        self._check_names(existing_names)
        for register in self._actors.values():
            register(broker)

    def _check_names(self, names: Collection[str]) -> None:
        overlap = self._actors.keys() & names
        if overlap:
            duplicates = ", ".join(sorted(overlap))
            raise ValueError(f"Actor names already registered: {duplicates}.")
