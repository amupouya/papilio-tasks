from asyncio import run, timeout
from contextlib import aclosing
from os import environ
from uuid import uuid4

import pytest
from taskiq import BrokerMessage
from taskiq.brokers.inmemory_broker import InmemoryResultBackend
from taskiq.receiver import Receiver

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitRouter,
)
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware


def test_smart_retry_uses_the_same_base_delay_for_each_rabbitmq_attempt() -> None:
    url = environ.get("PAPILIO_TEST_RABBITMQ_URL")
    if url is None:
        pytest.skip("Set PAPILIO_TEST_RABBITMQ_URL to verify RabbitMQ retry delays.")

    name = f"retry-delay-{uuid4().hex}"
    delays: list[float] = []

    class ObserveTransport(AioPikaBroker):
        async def kick(self, message: BrokerMessage) -> None:
            await super().kick(message)
            if "_retries" in message.labels:
                delays.append(float(message.labels["delay"]))

    def factory(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
        return ObserveTransport(
            url,
            exchange=exchange,
            task_queues=queues,
            delay_queue=Queue(name=f"{name}-delay"),
        )

    router = RabbitRouter(queue=name)

    @router.task(retry=Retry(max_retries=4, on=(TimeoutError,)))
    async def report() -> None:
        raise TimeoutError("Report remains unavailable")

    @router.task(retry=False)
    async def no_retry() -> None:
        raise ValueError("Disabled retry")

    app = RabbitApp(url, exchange=name, queue=name, broker_factory=factory)
    app.include_router(router)
    backend = InmemoryResultBackend[None]()
    worker = app.create_broker().with_result_backend(backend)
    worker.with_middlewares(
        SmartRetryMiddleware(
            default_retry_label=True,
            default_delay=0.1,
            use_delay_exponent=True,
            max_delay_exponent=0.35,
            types_of_exceptions=(ValueError,),
        )
    )
    worker.is_worker_process = True

    async def verify() -> None:
        async with timeout(12), worker, aclosing(worker.listen()) as deliveries:
            async with app.producer() as producer:
                disabled = await producer.send(no_retry)
                job = await producer.send(report)
            receiver = Receiver(worker, max_async_tasks=4)
            await receiver.callback(await anext(deliveries), raise_err=True)
            disabled_result = await backend.get_result(disabled.task_id)
            with pytest.raises(ValueError, match="Disabled retry"):
                disabled_result.raise_for_error()
            assert delays == []

            for _ in range(4):
                await receiver.callback(await anext(deliveries), raise_err=True)
                assert not await backend.is_result_ready(job.task_id)
            await receiver.callback(await anext(deliveries), raise_err=True)
            terminal = await backend.get_result(job.task_id)
            with pytest.raises(TimeoutError, match="Report remains unavailable"):
                terminal.raise_for_error()
            assert delays == pytest.approx([0.1, 0.2, 0.3, 0.35])

    run(verify())
