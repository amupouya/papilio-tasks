# Run a pipeline across feature modules

Use the [local wheel and Redis setup](quickstart.md#install-a-broker-and-the-cli). This example connects a billing actor to a notification actor. The feature modules declare their actors and queues. The worker module owns registration, and the sending application chooses when to submit the pipeline.

## Declare the actors and pipeline

Save `notifications.py`.

```python
from papilio_tasks.dramatiq import ActorRouter

router = ActorRouter(queue_name="mail")


@router.actor()
def email_invoice(invoice_id: str) -> None:
    print(f"Sending {invoice_id}", flush=True)
```

Save `billing.py`.

```python
from papilio_tasks.dramatiq import ActorRouter, Pipeline

from notifications import email_invoice

router = ActorRouter(queue_name="billing")


@router.actor(max_retries=2)
async def prepare_invoice(order_id: str) -> str:
    return f"invoice:{order_id}"


issue_invoice = Pipeline.start(prepare_invoice).then(email_invoice)
```

The first actor defines the parameters for `producer.run()`. Each `.then()` accepts an actor whose positional input can receive the previous actor's return value. Dramatiq forwards that value using its normal message encoding. A retry applies to the failing stage. Once that stage fails permanently, subsequent stages do not run. Actors that perform side effects should tolerate redelivery.

## Register actors and start the worker

Save `connection.py`.

```python
from os import environ

from papilio_tasks.dramatiq.brokers.redis import RedisBroker


def create_broker() -> RedisBroker:
    return RedisBroker(url=environ["REDIS_URL"], namespace="demo-dramatiq")
```

Save `worker.py`.

```python
from papilio_tasks.dramatiq.middlewares import AsyncIO

from billing import router as billing_router
from connection import create_broker
from notifications import router as notification_router

broker = create_broker()
broker.add_middleware(AsyncIO())
broker.include_router(billing_router)
broker.include_router(notification_router)
```

```bash
papilio-dramatiq worker run worker:broker --processes 1 --threads 2 --queues billing mail
```

## Submit from async code

Save `send_pipeline.py`.

```python
from asyncio import run

from papilio_tasks.dramatiq import open_producer

from billing import issue_invoice
from connection import create_broker


async def send() -> None:
    async with open_producer(create_broker) as producer:
        await producer.run(issue_invoice, order_id="ORD-42")


if __name__ == "__main__":
    run(send())
```

Run `python send_pipeline.py` in a second terminal. The worker prints `Sending invoice:ORD-42`. The worker and sender each create their own broker. The sender only imports the pipeline and its connection configuration.

In an API, event consumer, or scheduler, open the producer once in that process's lifespan and pass it to the code submitting work. `await producer.send(actor, ...)` handles a standalone actor. `await producer.run(sequence, ...)` completes after the initial native enqueue. The worker proceeds independently. The scope reuses a single publishing thread and waits for active I/O before closing its broker. A call cancelled after submission can still publish its message. RabbitMQ confirmation behavior follows the configured `confirm_delivery` setting.

Use a new broker in the producer factory. A Papilio Redis broker closes its own connections on scope exit and leaves a caller-supplied Redis client or connection pool with its existing owner.

If the sender already uses Dishka, [provide the producer through its application container](dishka.md#share-a-producer-in-the-sending-application).

## Use native composition for custom steps

Use `pipeline` and `group` from `papilio_tasks.dramatiq.pipelines` for dynamic messages or advanced native options. Build every job on `producer.broker` so its transport matches the producer. For example, start two independent invoice pipelines as one group inside the producer scope.

```python
from papilio_tasks.dramatiq.pipelines import group

first = issue_invoice.build(producer.broker, "ORD-43")
second = issue_invoice.build(producer.broker, "ORD-44")
jobs = group([first, second], broker=producer.broker)
await producer.run_native(jobs)
```

For a single prepared message, use `actor.message_with_options(...)` and `await producer.enqueue(message, delay=...)`. Native delays are in milliseconds. Use `pipe_ignore=True` on a receiving message when it should ignore the preceding result. [Dramatiq composition](https://dramatiq.io/cookbook.html#composition)
