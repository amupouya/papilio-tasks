# Recover failed deliveries and keep database writes consistent

Continue with the [modular RabbitMQ quickstart](quickstart.md). This guide uses RabbitMQ for delivery and PostgreSQL for atomic event writes and consumer deduplication.

## Choose a native delivery policy

| Transport | Native behavior and Papilio configuration |
| --- | --- |
| RabbitMQ quorum queue | Use `RabbitRetryQueue` for bounded broker redelivery and a dead-letter exchange. Select the transient exceptions with `retry_on=`. |
| NATS JetStream | Set `ConsumerConfig(max_deliver=...)` and `AckPolicy.NACK_ON_ERROR` on a durable subscription. The limit includes the original delivery. A max-deliveries advisory reports exhaustion. |
| AIOKafka or Confluent Kafka | Set `AckPolicy.NACK_ON_ERROR` on the consumer group. FastStream seeks the failed partition back to the offset. The policy has no native count limit or dead-letter destination. |
| Redis Streams | Use a consumer group with `StreamSub(..., claim_min_idle_time=...)` and `AckPolicy.NACK_ON_ERROR` to recover pending entries. This option takes milliseconds and uses Redis 8.4 or newer. A reclaim timeout needs to exceed normal processing time. |
| Redis Lists, Redis Pub/Sub and Core NATS | Delivery to the handler has no broker-managed failed-handler redelivery policy through these adapters. |
| MQTT | QoS controls delivery of the MQTT message. The FastStream adapter does not provide a retry count or dead-letter policy for handler failures. |

The broker keeps these semantics when an application uses the same event contract on different transports. [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues) · [JetStream consumers](https://docs.nats.io/nats-concepts/jetstream/consumers) · [FastStream acknowledgements](https://faststream.ag2.ai/latest/getting-started/acknowledgement/) · [Redis XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)

## Install PostgreSQL support

Add the Outbox and Inbox extras. The Outbox extra installs `asyncpg`, which this example uses for both adapters.

```bash
python -m pip install 'papilio-tasks[faststream-outbox-postgresql,faststream-inbox-postgresql-dishka]==4.0.0'
```

For a local wheel, use `python -m pip install "${WHEEL}[faststream-outbox-postgresql,faststream-inbox-postgresql-dishka]"`.

```bash
docker run --rm -d --name papilio-events-postgres \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_USER=papilio -e POSTGRES_PASSWORD=papilio postgres:17-alpine
export DATABASE_URL=postgresql+asyncpg://papilio:papilio@127.0.0.1:5432/papilio
```

Save the local table setup as `storage.py`. In an application, use your migration tool to apply the declared tables.

```python
from asyncio import run
from os import environ

from sqlalchemy import Column, MetaData, String, Table
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from papilio_tasks.faststream.inbox.postgresql import make_inbox_table
from papilio_tasks.faststream.outbox.postgresql import PostgresOutbox, make_outbox_table

metadata = MetaData()
orders = Table("orders", metadata, Column("id", String, primary_key=True))
invoices = Table("invoices", metadata, Column("order_id", String, primary_key=True))

outbox_table = make_outbox_table(metadata, table_name="order_outbox")
inbox_table = make_inbox_table(metadata, table_name="billing_inbox")
outbox = PostgresOutbox(table=outbox_table)

engine = create_async_engine(environ["DATABASE_URL"])
sessions = async_sessionmaker(engine)


async def create_tables() -> None:
    try:
        async with engine.begin() as connection:
            await connection.run_sync(metadata.create_all)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    run(create_tables())
```

Run `python storage.py` before starting the relay.

## Keep retry and deduplication with billing

Save the reliable billing feature as `reliable_billing.py`.

```python
from collections.abc import AsyncIterator

from dishka import Provider, Scope, provide
from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from papilio_tasks.faststream.brokers.rabbit import (
    RabbitEvent,
    RabbitMessage,
    RabbitQueue,
    RabbitRetryQueue,
    RabbitRouter,
)
from papilio_tasks.faststream.dependencies.dishka import FromDishka
from papilio_tasks.faststream.inbox.postgresql import Inbox
from papilio_tasks.faststream.inbox.postgresql.dishka import InboxProvider

from events import OrderPlaced, order_placed
from storage import inbox_table, invoices, sessions

dead_letter = RabbitEvent(
    OrderPlaced,
    name="orders.failed",
    exchange="papilio.orders.failed",
    routing_key="billing",
)
billing_queue = RabbitRetryQueue(
    "papilio.billing.reliable",
    routing_key="placed",
    retries=2,
    retry_on=(TimeoutError,),
    dead_letter_exchange=dead_letter.exchange.name,
    dead_letter_routing_key=dead_letter.routing_key,
)
dead_queue = RabbitQueue("papilio.billing.failed", routing_key="billing")
router = RabbitRouter(queue=billing_queue)
inbox_provider = InboxProvider(inbox_table)


class Sessions(Provider):
    @provide(scope=Scope.REQUEST)
    async def session(self) -> AsyncIterator[AsyncSession]:
        async with sessions() as session:
            yield session


@router.subscriber(order_placed)
async def invoice(
    event: OrderPlaced,
    message: RabbitMessage,
    session: FromDishka[AsyncSession],
    inbox: FromDishka[Inbox],
) -> None:
    event_id = message.raw_message.message_id
    if not event_id:
        raise ValueError("An event ID is required for the billing inbox.")
    if event.order_id == "FAIL":
        raise TimeoutError("Simulated billing outage")

    async with session.begin():
        inserted = await inbox.claim(scope="billing.invoice", message_id=event_id)
        if not inserted:
            print(f"Duplicate ignored for {event.order_id}", flush=True)
            return
        statement = insert(invoices).values(order_id=event.order_id)
        await session.execute(statement)

    print(f"Invoice created for {event.order_id}", flush=True)


@router.subscriber(dead_letter, queue=dead_queue)
async def inspect_failure(event: OrderPlaced) -> None:
    print(f"Dead letter for {event.order_id}", flush=True)
```

The inbox marker and invoice commit together. A failed transaction rolls both writes back, so a later delivery can try again. A repeated event ID in another consumer scope is independent. Outbox delivery carries the same message ID across relay attempts. The dead-letter handler prints and acknowledges failures for this walkthrough. Use an operational consumer or leave messages in the durable queue when they need later inspection. [Transactional Inbox](https://github.com/modern-python/sqlalchemy-inbox)

Save the new composition root as `reliable_worker.py`.

```python
from os import environ

from papilio_tasks.faststream.brokers.rabbit import RabbitApp

import notifications
import reliable_billing
from storage import engine

app = RabbitApp(environ["RABBITMQ_URL"])
app.include_router(reliable_billing.router)
app.include_router(notifications.router)
app.use_dishka(reliable_billing.Sessions(), reliable_billing.inbox_provider)
app.after_shutdown(engine.dispose)
```

Stop the quickstart worker before starting this one. Quorum queue settings apply when the queue is declared, so this example uses a new billing queue. Start the new worker before publishing to give RabbitMQ time to declare and bind the dead-letter destination.

```bash
papilio-faststream worker run reliable_worker:app
```

Run `python send.py FAIL` to see the original attempt plus two broker retries, then `Dead letter for FAIL`. Notifications receives its own copy independently. Run `python send.py ORD-42` twice while the worker is running. Billing prints an invoice once and reports the duplicate on the second delivery.

## Publish from the same transaction as the order

Save the order writer as `place_order.py`.

```python
from asyncio import run
from sys import argv

from sqlalchemy import insert

from events import OrderPlaced, order_placed
from storage import engine, orders, outbox, sessions


async def place(order_id: str) -> None:
    try:
        async with sessions.begin() as session:
            statement = insert(orders).values(id=order_id)
            await session.execute(statement)
            event = OrderPlaced(order_id=order_id)
            await outbox.writer(session).publish(order_placed, event)
        print(f"Order and event committed for {order_id}", flush=True)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    run(place(argv[1] if len(argv) > 1 else "ORD-43"))
```

Save the publisher process as `relay.py`.

```python
from os import environ

from papilio_tasks.faststream.brokers.rabbit import RabbitApp

from storage import engine, outbox

publisher = RabbitApp(environ["RABBITMQ_URL"])
app = outbox.create_relay(engine, target=publisher)
app.after_shutdown(engine.dispose)
```

With the worker up, write an order while the relay is stopped.

```bash
python place_order.py ORD-43
```

The order writer prints `Order and event committed for ORD-43`. Start the relay in another terminal.

```bash
papilio-faststream outbox run relay:app
```

The relay publishes the stored event and completes its row after RabbitMQ confirms acceptance. The worker prints `Invoice created for ORD-43` and `Notification sent for ORD-43`. If PostgreSQL committed the order and outbox row but the relay was unavailable, restarting the relay picks up that row. Consumer delivery can repeat, so billing uses its inbox to protect the invoice transaction. [FastStream Outbox](https://github.com/modern-python/faststream-outbox)
