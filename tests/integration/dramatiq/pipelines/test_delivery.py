from __future__ import annotations

from asyncio import Queue, get_running_loop, run, timeout
from collections.abc import Callable
from typing import TYPE_CHECKING
from uuid import uuid4

from dramatiq import Worker

from papilio_tasks.dramatiq import ActorRouter, Pipeline, Retry, open_producer
from papilio_tasks.dramatiq.middlewares import AsyncIO
from papilio_tasks.dramatiq.pipelines import group, pipeline

if TYPE_CHECKING:
    from papilio_tasks.dramatiq.brokers.rabbitmq import RabbitmqBroker
    from papilio_tasks.dramatiq.brokers.redis import RedisBroker


def test_producer_runs_independent_pipelines_and_native_groups(
    make_broker: Callable[[], RabbitmqBroker | RedisBroker],
) -> None:
    async def verify() -> None:
        identifier = uuid4().hex
        billing = ActorRouter(queue_name=f"billing-{identifier}")
        mail = ActorRouter(queue_name=f"mail-{identifier}")
        loop = get_running_loop()
        received = Queue[str]()
        failures = Queue[object]()
        attempts: dict[str, int] = {}

        @billing.actor()
        def exhausted(message: dict[str, object], _retry: dict[str, object]) -> None:
            loop.call_soon_threadsafe(failures.put_nowait, message["args"])

        @billing.actor(
            max_retries=1,
            min_backoff=20,
            max_backoff=50,
            on_retry_exhausted=exhausted.actor_name,
        )
        async def invoice(order_id: str) -> str:
            attempts[order_id] = attempts.get(order_id, 0) + 1
            if order_id == "retry" and attempts[order_id] == 1:
                raise Retry(delay=20)
            if order_id == "fail":
                raise ValueError("invoice failed")
            return f"invoice:{order_id}"

        @mail.actor()
        def email(invoice_id: str) -> None:
            loop.call_soon_threadsafe(received.put_nowait, invoice_id)

        chain = Pipeline.start(invoice).then(email)
        consumer = make_broker()
        consumer.add_middleware(AsyncIO())
        consumer.include_router(billing)
        consumer.include_router(mail)
        worker = Worker(consumer, worker_threads=2, worker_timeout=60)
        worker.start()
        try:
            async with open_producer(make_broker) as producer, timeout(12):
                await producer.run(chain, "retry")
                assert await received.get() == "invoice:retry"

                previous = invoice.message("ignored")
                following = email.message_with_options(
                    args=("fixed",), pipe_ignore=True
                )
                native = pipeline([previous, following], broker=producer.broker)
                other = chain.build(producer.broker, order_id="group")
                jobs = group([native, other], broker=producer.broker)
                await producer.run_native(jobs)
                assert {await received.get(), await received.get()} == {
                    "fixed",
                    "invoice:group",
                }

                await producer.run(chain, "fail")
                assert await failures.get() == ["fail"]
                queued = await producer.send(email, "standalone")
                assert queued.queue_name == email.queue_name
                assert await received.get() == "standalone"
        finally:
            worker.stop()
            consumer.close()

        assert attempts == {"retry": 2, "ignored": 1, "group": 1, "fail": 2}

    run(verify())
