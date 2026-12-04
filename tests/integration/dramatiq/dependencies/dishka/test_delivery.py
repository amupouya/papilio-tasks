from __future__ import annotations

from asyncio import get_running_loop, run, to_thread
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from dataclasses import dataclass
from threading import get_ident
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from dishka import (
    Provider,
    Scope,
    make_async_container,
    make_container,
    provide,  # pyright: ignore[reportUnknownVariableType]
)
from dramatiq import Worker
from dramatiq.results import Results
from dramatiq.results.backends.stub import StubBackend

from papilio_tasks.dramatiq import ActorRouter, Message, Pipeline, Producer, Retry
from papilio_tasks.dramatiq.dependencies.dishka import (
    FromDishka,
    ProducerProvider,
    inject,
    setup_dishka,
)

if TYPE_CHECKING:
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker


@dataclass(frozen=True)
class Billing:
    worker_thread: int


@dataclass(frozen=True)
class Mail:
    prefix: str


def test_dishka_injects_each_attempt_in_a_real_pipeline(
    make_broker: Callable[[], RabbitmqBroker | RedisBroker],
) -> None:
    async def verify() -> None:
        attempts: list[Billing] = []
        errors: list[Retry] = []
        released: list[Billing] = []
        app_threads: list[int] = []
        sync_lifecycle: list[str] = []

        class BillingProvider(Provider):
            @provide(scope=Scope.APP)
            async def worker_thread(self) -> AsyncIterator[int]:
                app_threads.append(get_ident())
                try:
                    yield get_ident()
                finally:
                    app_threads.append(get_ident())

            @provide(scope=Scope.REQUEST)
            async def billing(
                self, worker_thread: int
            ) -> AsyncGenerator[Billing, BaseException | None]:
                service = Billing(worker_thread)
                try:
                    error = yield service
                    if isinstance(error, Retry):
                        errors.append(error)
                finally:
                    released.append(service)

        class MailProvider(Provider):
            @provide(scope=Scope.APP)
            def prefix(self) -> Iterator[str]:
                sync_lifecycle.append("open app")
                try:
                    yield "Sent"
                finally:
                    sync_lifecycle.append("close app")

            @provide(scope=Scope.REQUEST)
            def mail(self, prefix: str) -> Iterator[Mail]:
                try:
                    yield Mail(prefix)
                finally:
                    sync_lifecycle.append("close attempt")

        identifier = uuid4().hex
        router = ActorRouter(queue_name=f"billing-{identifier}")
        temporary = Retry(delay=20)

        @router.actor(max_retries=1)
        @inject
        async def invoice(billing: FromDishka[Billing], order_id: str) -> str:
            assert billing.worker_thread == get_ident()
            assert get_running_loop().is_running()
            attempts.append(billing)
            if len(attempts) == 1:
                raise temporary
            return f"invoice:{order_id}"

        @router.actor(queue_name=f"mail-{identifier}", store_results=True)
        @inject
        def email(mail: FromDishka[Mail], invoice_id: str) -> str:
            return f"{mail.prefix} {invoice_id}"

        flow = Pipeline.start(invoice).then(email)
        backend = StubBackend()
        broker = make_broker()
        broker.add_middleware(Results(backend=backend))
        synchronous = make_container(MailProvider())
        asynchronous = make_async_container(BillingProvider())
        setup_dishka(broker, container=synchronous, async_container=asynchronous)
        broker.include_router(router)
        worker = Worker(broker, worker_threads=2, worker_timeout=60)
        worker.start()

        sender = make_async_container(ProducerProvider(make_broker))
        try:
            producer = await sender.get(Producer)
            assert await sender.get(Producer) is producer
            job = await producer.run(flow, order_id="42")
            last: Message[str] = job.messages[-1]  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
            result = await to_thread(
                last.get_result, backend=backend, block=True, timeout=8000
            )
            assert result == "Sent invoice:42"
        finally:
            await sender.close()
            worker.stop()
            broker.close()

        with pytest.raises(RuntimeError, match="producer is closed"):
            await producer.run(flow, "closed")
        assert len(attempts) == 2 and attempts[0] is not attempts[1]
        assert all(
            attempt is release
            for attempt, release in zip(attempts, released, strict=True)
        )
        assert errors == [temporary]
        assert app_threads == [attempts[0].worker_thread] * 2
        assert app_threads[0] != get_ident()
        assert sync_lifecycle == ["open app", "close attempt", "close app"]

    run(verify())
