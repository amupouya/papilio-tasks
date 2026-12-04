from asyncio import Barrier, Queue, run, timeout
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass
from uuid import uuid4

import pytest
from dishka import Provider, Scope, make_async_container
from faststream import FastStream
from faststream.context import ContextRepo
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.nats import (
    NatsApp,
    NatsBroker,
    NatsEvent,
    NatsRouter,
)
from papilio_tasks.faststream.brokers.rabbit import (
    RabbitApp,
    RabbitBroker,
    RabbitEvent,
    RabbitRouter,
)
from papilio_tasks.faststream.dependencies.dishka import (
    FastStreamProvider,
    FromDishka,
    setup_dishka,
)


class OrderPlaced(BaseModel):
    order_id: str


class AppResource:
    pass


@dataclass(eq=False)
class RequestResource:
    app: AppResource


class Resources(Provider):
    def __init__(self) -> None:
        super().__init__()
        self.closed: Queue[tuple[RequestResource, BaseException | None]] = Queue()
        self.app_closes = 0
        self.provide(self._app_resource, scope=Scope.APP)
        self.provide(self._request, scope=Scope.REQUEST)

    async def _app_resource(self) -> AsyncIterator[AppResource]:
        yield AppResource()
        self.app_closes += 1

    async def _request(
        self, app: AppResource, context: ContextRepo
    ) -> AsyncGenerator[RequestResource, BaseException | None]:
        assert context.get_local("dishka") is not None
        resource = RequestResource(app)
        error = yield resource
        self.closed.put_nowait((resource, error))


def test_dishka_isolates_concurrent_subscribers_and_closes_the_owned_container(
    rabbit_url: str, nats_url: str
) -> None:
    suffix = uuid4().hex[:12]
    name = f"papilio.orders.{suffix}"
    invoices = RabbitEvent(
        OrderPlaced, name="orders.placed", exchange=name, routing_key="orders"
    )
    notifications = NatsEvent(OrderPlaced, name="orders.placed", subject=name)
    billing = RabbitRouter(queue=name)
    notices = NatsRouter()
    active: dict[str, RequestResource] = {}
    ready = Barrier(2)
    failure = RuntimeError("notification failed")

    @billing.subscriber(invoices)
    async def invoice(
        event: OrderPlaced, resource: FromDishka[RequestResource]
    ) -> None:
        active[event.order_id] = resource
        await ready.wait()

    @notices.subscriber(notifications)
    async def notify(event: OrderPlaced, resource: FromDishka[RequestResource]) -> None:
        active[event.order_id] = resource
        await ready.wait()
        raise failure

    rabbit = RabbitApp(rabbit_url)
    rabbit.include_router(billing)
    nats = NatsApp(nats_url)
    nats.include_router(notices)
    rabbit_broker = rabbit.broker
    nats_broker = nats.broker
    assert isinstance(rabbit_broker, RabbitBroker)
    assert isinstance(nats_broker, NatsBroker)
    worker = FastStream(rabbit_broker, nats_broker)
    resources = Resources()
    container = make_async_container(resources, FastStreamProvider())
    setup_dishka(container, worker, finalize_container=True)
    setup_dishka(container, worker, finalize_container=True)
    with pytest.raises(ValueError, match="different Dishka setup"):
        setup_dishka(container, worker)

    async def verify() -> None:
        async with (
            timeout(12),
            worker,
            rabbit.producer() as rabbit_producer,
            nats.producer() as nats_producer,
        ):
            connection = await nats_broker.connect()
            await connection.flush()
            order = OrderPlaced(order_id="invoice")
            await rabbit_producer.publish(invoices, order)
            notice = OrderPlaced(order_id="notice")
            await nats_producer.publish(notifications, notice)

            first = await resources.closed.get()
            second = await resources.closed.get()
            assert active["invoice"] is not active["notice"]
            assert active["invoice"].app is active["notice"].app
            assert {first, second} == {
                (active["invoice"], None),
                (active["notice"], failure),
            }
            assert resources.app_closes == 0
        assert resources.app_closes == 1

    run(verify())
