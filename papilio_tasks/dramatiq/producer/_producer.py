from asyncio import Lock, shield, wrap_future
from collections.abc import AsyncGenerator, Callable
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import ParamSpec, Protocol, TypeVar

from .._native import Broker, Message, group, pipeline
from ..pipelines import Pipeline
from ..routers import Actor

P = ParamSpec("P")
R = TypeVar("R")
T = TypeVar("T", group, pipeline)


class _Enqueue(Protocol):
    def __call__(
        self, message: Message[R], /, *, delay: int | None = None
    ) -> Message[R]: ...


class Producer:
    """Publish on an async application's behalf using one owned broker."""

    def __init__(self, broker: Broker, executor: ThreadPoolExecutor) -> None:
        self._broker = broker
        self._executor = executor
        self._enqueue: _Enqueue = broker.enqueue  # pyright: ignore[reportUnknownMemberType]
        self._slot = Lock()
        self._closed = False

    @property
    def broker(self) -> Broker:
        """The broker to use when composing native jobs for this producer."""
        return self._broker

    async def send(
        self, actor: Actor[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> Message[R]:
        """Enqueue one invocation and return its native message."""
        message = actor.message(*args, **kwargs)
        return await self.enqueue(message)

    async def enqueue(
        self, message: Message[R], /, *, delay: int | None = None
    ) -> Message[R]:
        """Publish a prepared message with an optional delay in milliseconds."""
        return await self._submit(self._enqueue, message, delay=delay)

    async def run(
        self, sequence: Pipeline[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> pipeline:
        """Publish the first message of a new native pipeline."""

        def publish() -> pipeline:
            job = sequence.build(self._broker, *args, **kwargs)
            job.run()  # pyright: ignore[reportUnknownMemberType]
            return job

        return await self._submit(publish)

    async def run_native(self, job: T, /, *, delay: int | None = None) -> T:
        """Start a prepared native pipeline or group and return it."""
        if job.broker is not self._broker:  # pyright: ignore[reportUnknownMemberType]
            raise ValueError("Build the job on this producer's broker.")

        def publish() -> None:
            job.run(delay=delay)  # pyright: ignore[reportUnknownMemberType]

        await self._submit(publish)
        return job

    async def _submit(
        self, publish: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs
    ) -> R:
        await self._slot.acquire()
        try:
            if self._closed:
                raise RuntimeError("The Dramatiq producer is closed.")
            work = self._executor.submit(publish, *args, **kwargs)
        except BaseException:
            self._slot.release()
            raise

        result = wrap_future(work)
        result.add_done_callback(lambda _: self._slot.release())
        return await shield(result)

    def _stop(self) -> None:
        self._closed = True


def _close_broker(opening: Future[Broker]) -> None:
    if opening.exception() is None:
        broker = opening.result()
        broker.close()


@asynccontextmanager
async def open_producer(
    create_broker: Callable[[], Broker],
) -> AsyncGenerator[Producer]:
    """Create and close a broker on the dedicated publishing thread."""
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="dramatiq-producer")
    opening = executor.submit(create_broker)
    try:
        broker = await shield(wrap_future(opening))
        producer = Producer(broker, executor)
        try:
            yield producer
        finally:
            producer._stop()  # pyright: ignore[reportPrivateUsage]
    finally:
        closing = executor.submit(_close_broker, opening)
        executor.shutdown(wait=False)
        await shield(wrap_future(closing))
