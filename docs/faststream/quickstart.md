# Build a modular FastStream application

Publish one order event from a separate process. The billing and notifications features receive it through their own RabbitMQ queues. Each feature defines its own subscriber. The worker module registers both routers on the broker created by `RabbitApp`.

## Install and start RabbitMQ

Use Python 3.11–3.14 and install the RabbitMQ, CLI and subscriber injection extras in a virtual environment.

```bash
python -m pip install 'papilio-tasks[faststream-rabbit,faststream-cli,faststream-dishka]==4.1.2'
```

To try a downloaded wheel before publication, set `WHEEL` to its absolute path and install the same extras.

```bash
python -m pip install "${WHEEL}[faststream-rabbit,faststream-cli,faststream-dishka]"
```

Use a running RabbitMQ instance or start a local one.

```bash
docker run --rm -d --name papilio-events-rabbit \
  -p 127.0.0.1:5672:5672 rabbitmq:4.4.1-alpine
export RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672/
```

Set `RABBITMQ_URL` in both terminals. Create the files below in the same directory.

## Define the event and the subscribers

Save the shared event contract as `events.py`.

```python
from pydantic import BaseModel

from papilio_tasks.faststream.brokers.rabbit import RabbitEvent


class OrderPlaced(BaseModel):
    order_id: str


order_placed = RabbitEvent(
    OrderPlaced,
    name="orders.placed",
    exchange="papilio.orders",
    routing_key="placed",
)
```

Save the billing feature as `billing.py`.

```python
from dishka import Provider, Scope

from papilio_tasks.faststream.brokers.rabbit import RabbitQueue, RabbitRouter
from papilio_tasks.faststream.dependencies.dishka import FromDishka

from events import OrderPlaced, order_placed


class Billing:
    def invoice(self, order_id: str) -> None:
        print(f"Invoice created for {order_id}", flush=True)


provider = Provider()
provider.provide(Billing, scope=Scope.REQUEST)

queue = RabbitQueue("papilio.billing", routing_key="placed", auto_delete=True)
router = RabbitRouter(queue=queue)


@router.subscriber(order_placed)
async def invoice(event: OrderPlaced, billing: FromDishka[Billing]) -> None:
    billing.invoice(event.order_id)
```

Save the notifications feature as `notifications.py`.

```python
from papilio_tasks.faststream.brokers.rabbit import RabbitQueue, RabbitRouter

from events import OrderPlaced, order_placed

queue = RabbitQueue("papilio.notifications", routing_key="placed", auto_delete=True)
router = RabbitRouter(queue=queue)


@router.subscriber(order_placed)
async def notify(event: OrderPlaced) -> None:
    print(f"Notification sent for {event.order_id}", flush=True)
```

Both queues bind to the same exchange and routing key. RabbitMQ routes a copy to each queue. The features can run in separate processes by composing each router in a different worker module.

Each RabbitMQ queue in a Papilio app has one subscriber declaration. A feature router can handle more event types by giving each subscriber its own queue. Set the default with `RabbitRouter(queue=...)` and pass `queue=` to additional subscriber decorators. A queue name passed as a string binds to the event's routing key. Multiple worker processes running the same app can share each queue and split its deliveries.

## Compose a worker and publish an event

Save the worker entry point as `worker.py`.

```python
from os import environ

from papilio_tasks.faststream.brokers.rabbit import RabbitApp

import billing
import notifications

app = RabbitApp(environ["RABBITMQ_URL"])
app.include_router(billing.router)
app.include_router(notifications.router)
app.use_dishka(billing.provider)
```

Save the sender as `send.py`. It imports the shared contract and creates its own producer.

```python
from asyncio import run
from os import environ
from sys import argv

from papilio_tasks.faststream.brokers.rabbit import RabbitApp

from events import OrderPlaced, order_placed


async def main(order_id: str) -> None:
    app = RabbitApp(environ["RABBITMQ_URL"])
    event = OrderPlaced(order_id=order_id)
    async with app.producer() as producer:
        await producer.publish(
            order_placed, event, message_id=f"orders.placed:{order_id}"
        )


if __name__ == "__main__":
    run(main(argv[1] if len(argv) > 1 else "ORD-42"))
```

Start the worker in one terminal and wait for the startup log.

```bash
papilio-faststream worker run worker:app
```

In an interactive terminal, the worker shows the shared Papilio CLI startup panel and uses Rich for its native runtime and delivery logs. The logs show the broker's destination and message ID, and the original exception appears in the traceback. `--log-level` controls verbosity. Use `NO_COLOR=1` for plain output or pass `--log-config` to supply a FastStream logging configuration. The outbox relay uses the same terminal display.

Publish from the other terminal.

```bash
python send.py ORD-42
```

The worker prints these two lines. Their order can vary.

```text
Invoice created for ORD-42
Notification sent for ORD-42
```

For a long-running sender, keep the producer context open for the process lifespan and reuse it across sends. The example uses one stable event ID per order. In an application that emits several events for an order, assign a distinct ID to each logical event.

## Configure worker middleware

Add middleware where you compose the app. For example, add these lines in `worker.py` to log deliveries that take at least one second and cancel processing after five seconds.

```python
from papilio_tasks.faststream.middlewares import (
    SlowMessageMiddleware,
    TimeoutMiddleware,
)

app.add_middleware(SlowMessageMiddleware(1.0))
app.add_middleware(TimeoutMiddleware(5.0))
```

Start the same worker target. The app owns the subscriber broker, middleware and Dishka container, and closes them on shutdown. Use `async with app` when embedding the worker and `app.broker` when you need to access the configured native broker for operations such as declaring an exchange.

For advanced composition, attach another native broker explicitly with FastStream's `app.add_broker()`. App middleware applies to each broker attached before you register the middleware.

[Add retries, Outbox and Inbox to this application](reliability.md).
