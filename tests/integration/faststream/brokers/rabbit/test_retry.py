from asyncio import Queue, gather, run, timeout
from collections import defaultdict
from types import TracebackType
from uuid import uuid4

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitBroker,
    RabbitEvent,
    RabbitExchange,
    RabbitMessage,
    RabbitQueue,
    RabbitRetryQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.middlewares import BaseMiddleware


def test_quorum_retry_recovers_and_dead_letters_exhausted_or_permanent_failures(
    rabbit_url: str,
) -> None:
    key = f"papilio.retry.{uuid4().hex[:12]}"
    failed_queue = f"{key}.failed"
    exchange = RabbitExchange(key)
    dead_exchange = RabbitExchange(f"{key}.dead")
    event = RabbitEvent(
        str, name="orders.placed", exchange=exchange, routing_key="placed"
    )
    dead_event = RabbitEvent(
        str, name="orders.failed", exchange=dead_exchange, routing_key=failed_queue
    )
    queue = RabbitRetryQueue(
        key,
        routing_key="placed",
        retries=2,
        dead_letter_exchange=dead_exchange.name,
        dead_letter_routing_key=failed_queue,
        retry_on=(TimeoutError,),
    )
    billing = RabbitRouter(queue=queue)
    dead_letters = RabbitRouter(queue=failed_queue)
    attempts: defaultdict[str, int] = defaultdict(int)
    succeeded: Queue[str] = Queue()
    received: Queue[tuple[str, str]] = Queue()
    observed: Queue[BaseException] = Queue()
    transient = TimeoutError("billing service temporarily unavailable")
    permanent = ValueError("invalid order")

    class ObserveError(BaseMiddleware):
        async def after_processed(
            self,
            exc_type: type[BaseException] | None = None,
            exc_val: BaseException | None = None,
            exc_tb: TracebackType | None = None,
        ) -> bool:
            if exc_val is not None:
                observed.put_nowait(exc_val)
            return False

    @billing.subscriber(event)
    async def invoice(order_id: str) -> None:
        attempts[order_id] += 1
        if order_id == "recover" and attempts[order_id] == 1:
            raise transient
        if order_id == "exhaust":
            raise TimeoutError("billing service unavailable")
        if order_id == "invalid":
            raise permanent
        succeeded.put_nowait(order_id)

    @dead_letters.subscriber(dead_event)
    async def store_failed(order_id: str, message: RabbitMessage) -> None:
        received.put_nowait((order_id, message.message_id))

    app = RabbitApp(rabbit_url)
    app.include_router(billing)
    app.include_router(dead_letters)
    app.add_middleware(ObserveError)

    async def verify() -> None:
        try:
            async with timeout(15), app, app.producer() as producer:
                await producer.publish(event, "recover", message_id="recover-id")
                assert await succeeded.get() == "recover"
                assert await observed.get() is transient
                assert attempts["recover"] == 2

                await producer.publish(event, "exhaust", message_id="exhaust-id")
                assert await received.get() == ("exhaust", "exhaust-id")
                assert attempts["exhaust"] == 3
                errors = await gather(*(observed.get() for _ in range(3)))
                assert all(isinstance(error, TimeoutError) for error in errors)

                await producer.publish(event, "invalid", message_id="invalid-id")
                assert await received.get() == ("invalid", "invalid-id")
                assert await observed.get() is permanent
                assert attempts["invalid"] == 1
        finally:
            broker = RabbitBroker(rabbit_url)
            async with broker:
                native_queue = await broker.declare_queue(queue)
                await native_queue.delete(if_unused=False, if_empty=False)
                dlq = RabbitQueue(failed_queue)
                native_dlq = await broker.declare_queue(dlq)
                await native_dlq.delete()
                native_exchange = await broker.declare_exchange(exchange)
                await native_exchange.delete()
                native_dead_exchange = await broker.declare_exchange(dead_exchange)
                await native_dead_exchange.delete()

    run(verify())
