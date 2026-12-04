from contextvars import ContextVar

from dramatiq import Worker
from dramatiq.asyncio import get_event_loop_thread
from dramatiq.broker import MessageProxy
from dramatiq.middleware import AsyncIO, Middleware

from ..._native import Broker
from ._native import AsyncContainer, Container

sync_container: ContextVar[Container | None] = ContextVar(
    "dramatiq_dishka_sync_container", default=None
)
async_container: ContextVar[AsyncContainer | None] = ContextVar(
    "dramatiq_dishka_async_container", default=None
)


class _Dishka(Middleware):
    def __init__(
        self,
        container: Container | None,
        asynchronous: AsyncContainer | None,
        *,
        finalize_container: bool,
    ) -> None:
        self._container = container
        self._async_container = asynchronous
        self._finalize_container = finalize_container

    def before_process_message(self, broker: Broker, message: MessageProxy) -> None:
        sync_container.set(self._container)
        async_container.set(self._async_container)

    def after_process_message(
        self,
        broker: Broker,
        message: MessageProxy,
        *,
        result: object = None,
        exception: BaseException | None = None,
    ) -> None:
        sync_container.set(None)
        async_container.set(None)

    def after_skip_message(self, broker: Broker, message: MessageProxy) -> None:
        self.after_process_message(broker, message)

    def after_worker_shutdown(self, broker: Broker, worker: Worker) -> None:
        if not self._finalize_container:
            return

        try:
            thread = get_event_loop_thread()
            if self._async_container is not None and thread is not None:
                close = self._async_container.close()
                thread.run_coroutine(close)
        finally:
            if self._container is not None:
                self._container.close()


def setup_dishka(
    broker: Broker,
    /,
    *,
    container: Container | None = None,
    async_container: AsyncContainer | None = None,
    finalize_container: bool = True,
) -> None:
    """Use worker-owned Dishka containers for sync and async actor attempts."""
    if container is None and async_container is None:
        raise ValueError("Pass a Dishka container or async_container.")
    if any(isinstance(item, _Dishka) for item in broker.middleware):
        raise ValueError("Dishka is already configured on this Dramatiq broker.")
    if async_container is not None and not any(
        isinstance(item, AsyncIO) for item in broker.middleware
    ):
        broker.add_middleware(AsyncIO())

    middleware = _Dishka(
        container, async_container, finalize_container=finalize_container
    )
    broker.add_middleware(middleware)
