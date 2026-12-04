# Kafka broker

Install the extra from the checkout and set `PAPILIO_KAFKA_SERVERS` to a Kafka bootstrap endpoint in the worker and sender environments.

```bash
python -m pip install '.[taskiq-kafka]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.kafka import KafkaRouter

billing = KafkaRouter(topic="papilio-billing")


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)
```

Compose the application and its broker factory in `kafka_app.py`.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.kafka import AioKafkaBroker, KafkaApp

servers = environ["PAPILIO_KAFKA_SERVERS"]


def broker_factory(
    *, kafka_topic: str, kafka_topics: tuple[str, ...]
) -> AioKafkaBroker:
    broker = AioKafkaBroker(servers, kafka_topic=kafka_topic, kafka_topics=kafka_topics)
    broker.configure_consumer(group_id="papilio-billing", auto_offset_reset="earliest")
    return broker


kafka = KafkaApp(topic="papilio-billing", broker_factory=broker_factory)
kafka.include_router(billing)
```

Expose the broker in `kafka_worker.py`.

```python
from kafka_app import kafka

broker = kafka.worker()
```

Send the task from `send_kafka.py`.

```python
from asyncio import run

from billing_tasks import invoice
from kafka_app import kafka


async def main() -> None:
    async with kafka.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Start `taskiq worker kafka_worker:broker --workers 1`, then run `python send_kafka.py`. The worker prints `Issued INV-42`.

## Configure topics and offsets

A task-level `topic` overrides its router's topic, which overrides the app default. `kafka.worker()` registers and listens to every selected topic. Pass `topics=("papilio-billing", "papilio-reports")` to restrict the worker to those topics. A long-running sender enters `kafka.producer()` once and uses one Kafka producer across the app's topics. Use `producer.kicker(invoice).with_topic(...)` for a native per-send override. The destination needs a worker configured for that task. [Taskiq Kafka adapter](https://github.com/taskiq-python/taskiq-aio-kafka)

A string topic declares a single-partition topic at startup when missing. To configure partitions, replication or topic options, have the factory turn a selected name into `Topic(name, TopicConfig(declare=True, num_partitions=3))`. Use `Topic(name)` for an infrastructure-managed topic. Keep the names requested by the app so worker subscriptions match the routes.

Replicas of the same worker can share a `group_id` so Kafka distributes partitions between them. Automatic commits follow the consumer's polling position and can advance while a task is still running. A restarted group begins at its committed offsets. [Kafka consumer offsets](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

## Schedule and retry Kafka tasks

Add this task to `billing_tasks.py` on the same `billing` router.

```python
from papilio_tasks.taskiq import Cron, Retry


@billing.task(
    name="billing.close_day",
    topic="papilio-billing-priority",
    schedule=Cron("0 2 * * *", offset="Asia/Tehran"),
    retry=Retry(2, on=(TimeoutError,)),
    labels={"feature": "billing"},
)
async def close_day() -> None:
    print("Closed billing day", flush=True)
```

Expose the worker and beat from the shared app.

```python
# kafka_worker.py
from kafka_app import kafka

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

broker = kafka.worker().with_middlewares(SimpleRetryMiddleware())
scheduler = Scheduler(kafka.worker())
```

Run `papilio-tasks broker run kafka_worker:broker` and `papilio-tasks scheduler beat kafka_worker:scheduler` in separate processes. Beat publishes `close_day` to `papilio-billing-priority` at 02:00 Tehran time. An immediate retry keeps the original task ID and topic. The producer's partitioner, configured in `broker_factory`, selects the partition for manual sends, retries and beat. Use `Interval(seconds)` for a fixed cadence or `ScheduleRouter.add()` for a scheduled call that needs arguments. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors) · [aiokafka producer configuration](https://aiokafka.readthedocs.io/en/latest/api.html)
