from asyncio import Event, Queue, gather, run, timeout
from types import TracebackType
from uuid import uuid4

from dishka import Provider, Scope, make_async_container
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitEvent,
    RabbitExchange,
    RabbitProducer,
    RabbitQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.brokers.rabbit.dishka import RabbitProducerProvider
from papilio_tasks.faststream.dependencies.dishka import FromDishka
from papilio_tasks.faststream.middlewares import (
    AckPolicy,
    BaseMiddleware,
    TimeoutMiddleware,
)


class OrderPlaced(BaseModel):
    order_id: str


class Billing:
    def invoice(self, order: OrderPlaced) -> str:
        return order.order_id


def test_publisher_without_subscribers_reaches_two_feature_routers(
    rabbit_url: str,
) -> None:
    prefix = f"papilio.events.{uuid4().hex[:12]}"
    orders = RabbitExchange(prefix, auto_delete=True)
    order_placed = RabbitEvent(
        OrderPlaced, name="orders.placed", exchange=orders, routing_key="order.placed"
    )
    billing = RabbitRouter(
        queue=RabbitQueue(
            f"{prefix}.billing", auto_delete=True, routing_key="order.placed"
        )
    )
    notifications = RabbitRouter(
        queue=RabbitQueue(
            f"{prefix}.notifications", auto_delete=True, routing_key="order.placed"
        )
    )
    billed: Queue[str] = Queue()
    notified: Queue[str] = Queue()
    observed: Queue[None] = Queue()

    class ObserveMessage(BaseMiddleware):
        async def on_receive(self) -> None:
            observed.put_nowait(None)

    @billing.subscriber(order_placed)
    async def create_invoice(event: OrderPlaced, service: FromDishka[Billing]) -> None:
        billed.put_nowait(service.invoice(event))

    @notifications.subscriber(order_placed)
    async def notify(event: OrderPlaced) -> None:
        notified.put_nowait(event.order_id)

    receiver = RabbitApp(rabbit_url)
    receiver.include_router(billing)
    receiver.include_router(notifications)
    receiver.add_middleware(ObserveMessage)
    provider = Provider()
    provider.provide(Billing, scope=Scope.REQUEST)
    receiver.use_dishka(provider)
    sender = RabbitApp(rabbit_url)

    async def verify() -> None:
        provider = RabbitProducerProvider(sender)
        container = make_async_container(provider)
        async with timeout(12), receiver, container:
            producer = await container.get(RabbitProducer)
            assert producer is await container.get(RabbitProducer)
            for order_id in ("ORD-42", "ORD-43"):
                event = OrderPlaced(order_id=order_id)
                await producer.publish(order_placed, event)
                outcomes = await gather(billed.get(), notified.get())
                assert outcomes == [order_id, order_id]
                await gather(observed.get(), observed.get())

    run(verify())


def test_subscriber_timeout_surfaces_the_error_and_worker_keeps_consuming(
    rabbit_url: str,
) -> None:
    prefix = f"papilio.timeout.{uuid4().hex[:12]}"
    exchange = RabbitExchange(prefix, auto_delete=True)
    queue = RabbitQueue(prefix, routing_key="placed", auto_delete=True)
    event = RabbitEvent(
        str, name="orders.placed", exchange=exchange, routing_key="placed"
    )
    router = RabbitRouter(queue=queue, ack_policy=AckPolicy.REJECT_ON_ERROR)
    failures: Queue[BaseException] = Queue()
    received: Queue[str] = Queue()
    block = Event()
    cleaned = Event()

    class ObserveFailure(BaseMiddleware):
        async def after_processed(
            self,
            exc_type: type[BaseException] | None = None,
            exc_val: BaseException | None = None,
            exc_tb: TracebackType | None = None,
        ) -> bool:
            if exc_val is not None:
                failures.put_nowait(exc_val)
            return False

    @router.subscriber(event)
    async def invoice(order_id: str) -> None:
        if order_id == "blocked":
            try:
                await block.wait()
            finally:
                cleaned.set()
        received.put_nowait(order_id)

    app = RabbitApp(rabbit_url)
    app.include_router(router)
    app.add_middleware(ObserveFailure)
    app.add_middleware(TimeoutMiddleware(0.25))

    async def verify() -> None:
        async with timeout(12), app, app.producer() as producer:
            await producer.publish(event, "blocked")
            failure = await failures.get()
            assert isinstance(failure, TimeoutError)
            assert cleaned.is_set()
            await producer.publish(event, "ORD-42")
            assert await received.get() == "ORD-42"

    run(verify())
