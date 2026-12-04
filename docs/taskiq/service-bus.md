# Azure Service Bus broker

Install the extra. Set `PAPILIO_SERVICE_BUS_CONNECTION` to the connection string for your Service Bus namespace. Create the `papilio-billing` queue, the `papilio-priority` topic and a `billing-worker` subscription on that topic. [Queues, topics and subscriptions](https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-queues-topics-subscriptions)

```bash
python -m pip install 'papilio-tasks[taskiq-service-bus]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.service_bus import Queue, ServiceBusRouter, Topic

billing = ServiceBusRouter(destination=Queue("papilio-billing"))


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


@billing.task(destination=Topic("papilio-priority"))
async def retry(invoice_id: str) -> None:
    print(f"Retried {invoice_id}", flush=True)
```

Compose the application in `bus_app.py`.

```python
from functools import partial
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.service_bus import (
    Destination,
    Queue,
    ServiceBusApp,
    ServiceBusBroker,
    ServiceBusClient,
    Source,
)

client_factory = partial(
    ServiceBusClient.from_connection_string,
    environ["PAPILIO_SERVICE_BUS_CONNECTION"],
)


def broker_factory(
    destinations: tuple[Destination, ...], source: Source | None
) -> ServiceBusBroker:
    return ServiceBusBroker(client_factory, destinations=destinations, source=source)


bus = ServiceBusApp(destination=Queue("papilio-billing"), broker_factory=broker_factory)
bus.include_router(billing)
```

Expose the broker instances in `bus_worker.py`.

```python
from bus_app import bus
from papilio_tasks.taskiq.brokers.service_bus import Subscription

queue_worker = bus.create_broker()
topic_worker = bus.create_broker(Subscription("papilio-priority", "billing-worker"))
```

Start `papilio-tasks broker run bus_worker:queue_worker --workers 1` and `papilio-tasks broker run bus_worker:topic_worker --workers 1` in separate terminals. Put the sender in `send_bus.py`.

```python
from asyncio import run

from billing_tasks import invoice, retry
from bus_app import bus


async def main() -> None:
    async with bus.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")
        await producer.kicker(retry).with_labels(delay=2).kiq(invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_bus.py`. The queue worker prints `Issued INV-42`. The subscription worker prints `Retried INV-42` after the scheduled delay.

## Routing and connection ownership

A task's destination overrides its router's destination, which overrides the app default. A worker consumes one queue or one subscription. Publishing to a topic delivers a copy to each matching subscription. Manage subscription filters on Service Bus. The broker supplies the native Taskiq `__task_name` and `__task_id` application properties.

Enter `bus.producer()` once during the sending process's lifespan. The broker opens a sender on first use of a destination and reuses it across sends. Concurrent calls serialize on each sender. The factory can choose the Azure SDK client, lock renewal duration and prefetch count. Close the scope after the application's sends finish. [Python Service Bus SDK](https://learn.microsoft.com/en-us/python/api/overview/azure/servicebus-readme)

## Schedule and retry Service Bus tasks

Add a recurring task to the `billing` router in `billing_tasks.py`.

```python
from papilio_tasks.taskiq import Cron, Retry


@billing.task(
    name="billing.close_day",
    schedule=Cron("0 2 * * *", offset="Asia/Tehran"),
    retry=Retry(2, on=(TimeoutError,)),
    labels={"feature": "billing"},
)
async def close_day() -> None:
    print("Closed billing day", flush=True)
```

In `bus_worker.py`, use one sending broker for beat. It can publish to the queues and topics registered by `include_router()`. Use `bus.create_scheduler(sources=[store])` to add an existing Taskiq schedule source.

```python
from bus_app import bus

from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware

queue_worker = bus.create_broker().with_middlewares(
    SmartRetryMiddleware(default_delay=5)
)
scheduler = bus.create_scheduler()
```

Run `papilio-tasks broker run bus_worker:queue_worker --workers 1` and `papilio-tasks scheduler beat bus_worker:scheduler` in separate processes. The worker asks Service Bus to enqueue a retry after the delay with the same Taskiq task ID. Use `SimpleRetryMiddleware()` for immediate retry. A retry sent to a topic is a new publication to all matching subscriptions. Use a queue when retries should go only to one group of competing workers. [Azure scheduled enqueue](https://learn.microsoft.com/en-us/python/api/azure-servicebus/azure.servicebus.aio.servicebussender?view=azure-python#azure-servicebus-aio-servicebussender-schedule-messages) · [Retry middleware guide](middlewares.md#delay-the-next-attempt)

## Delivery

Workers receive in PeekLock mode and use the SDK's lock renewer during processing. Taskiq's acknowledgement policy controls when the hook calls Service Bus `complete_message`. An uncompleted message can become available again after its lock is released or expires. The service handles delayed sends through scheduled enqueue. CI exercises AMQP delivery and settlement against AlmostServiceBus. [Azure Service Bus transfers and settlement](https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-transfers-locks-settlement), [AlmostServiceBus](https://github.com/gkinsman/AlmostServiceBus)
