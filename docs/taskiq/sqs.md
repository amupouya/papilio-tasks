# Amazon SQS brokers

Use `SQSRouter` to declare where each feature sends its tasks. Both adapters share the same router and app API. Choose the installation extra that fits your deployment.

Declare the tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.sqs import SQSRouter

billing = SQSRouter(queue="papilio-billing", group_id="invoices")


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


@billing.task(queue="papilio-priority.fifo")
async def retry(invoice_id: str) -> None:
    print(f"Retried {invoice_id}", flush=True)
```

## Select a broker

Set `AWS_REGION` and configure AWS credentials for both processes. For a local SQS-compatible service, set `SQS_ENDPOINT_URL` to its endpoint.

### Capo with queue declaration

```bash
python -m pip install 'papilio-tasks[taskiq-sqs]'
```

Create `sqs_app.py`. The adapter creates missing queues with the supplied options. Set `is_declare=False` on any queue managed by your infrastructure.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.sqs import SQSApp
from papilio_tasks.taskiq.brokers.sqs.capo import SQSBroker, SQSQueue


def broker_factory(queues: tuple[str, ...]) -> SQSBroker:
    settings = [
        SQSQueue(
            name=name,
            wait_time_seconds=10,
            options=(
                {"ContentBasedDeduplication": "true"} if name.endswith(".fifo") else {}
            ),
        )
        for name in queues
    ]
    return SQSBroker(
        settings,
        endpoint_url=environ.get("SQS_ENDPOINT_URL"),
        aws_region_name=environ["AWS_REGION"],
    )


sqs = SQSApp(queue="papilio-billing", broker_factory=broker_factory)
sqs.include_router(billing)
```

### aiobotocore with existing queues

```bash
python -m pip install 'papilio-tasks[taskiq-aio-sqs]'
```

Provision `papilio-billing` as a Standard queue and `papilio-priority.fifo` as a FIFO queue. The adapter can use the Taskiq task ID as the FIFO deduplication ID. Use this implementation of `sqs_app.py`.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.sqs import SQSApp
from papilio_tasks.taskiq.brokers.sqs.aio import SQSBroker, SQSQueue


def broker_factory(queues: tuple[str, ...]) -> SQSBroker:
    return SQSBroker(
        queues[0],
        endpoint_url=environ.get("SQS_ENDPOINT_URL"),
        region_name=environ["AWS_REGION"],
        use_task_id_for_deduplication=True,
    ).with_queues(
        *(
            SQSQueue(name=name, is_fifo=name.endswith(".fifo"), wait_time_seconds=10)
            for name in queues[1:]
        )
    )


sqs = SQSApp(queue="papilio-billing", broker_factory=broker_factory)
sqs.include_router(billing)
```

## Run the worker and sender

Expose the worker in `sqs_worker.py`.

```python
from sqs_app import sqs

broker = sqs.create_broker()
```

Start `papilio-tasks broker run sqs_worker:broker --workers 1`. Put the sender in `send_sqs.py`.

```python
from asyncio import run

from billing_tasks import invoice, retry
from sqs_app import sqs


async def main() -> None:
    async with sqs.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")
        await producer.send(retry, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_sqs.py`. The worker prints `Issued INV-42` and `Retried INV-42`. The queues are independent, so either line may appear first.

## Routing and delivery

The task queue overrides the router queue, which overrides the app queue. Call `sqs.create_broker(queues="papilio-priority.fifo")` to subscribe only to the FIFO queue. The factory creates a fresh native broker for the requested queue names. A long-running sender enters `sqs.producer()` once during its lifespan and sends to all registered queues through that broker.

For individual sends, `producer.kicker(retry).with_labels(group_id="customer-42")` overrides the router group. Destination labels use the selected adapter's name, `queue_name` for Capo and `queue` for aiobotocore. The chosen destination needs a worker with that task registered. Batching, polling, visibility extension and dead-letter queue policy are configured through the native adapter or SQS. [Capo adapter](https://github.com/taskiq-python/taskiq-sqs), [aiobotocore adapter](https://pypi.org/project/taskiq-aio-sqs/)

Taskiq deletes the message when it acknowledges it. An unacknowledged message becomes visible again when its visibility timeout expires. Use idempotent handlers and set visibility for the task's processing time. CI verifies both adapters against ElasticMQ. [SQS visibility timeout](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html)

Both extras also provide S3 result storage. Attach the selected result backend in the broker factory and retrieve results by task ID from a separate process. [S3 result storage](results.md#store-results-in-amazon-s3)

## Schedule and retry SQS tasks

Add this task to `billing_tasks.py` on the same `billing` router.

```python
from papilio_tasks.taskiq import Cron, Retry


@billing.task(
    name="billing.close_day",
    queue="papilio-priority.fifo",
    group_id="invoices",
    schedule=Cron("0 2 * * *", offset="Asia/Tehran"),
    retry=Retry(2, on=(TimeoutError,)),
    labels={"feature": "billing"},
)
async def close_day() -> None:
    print("Closed billing day", flush=True)
```

Expose the worker and scheduler from the app configured for either adapter.

```python
# sqs_worker.py
from sqs_app import sqs

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

broker = sqs.create_broker().with_middlewares(SimpleRetryMiddleware())
scheduler = sqs.create_scheduler()
```

Run the worker with `papilio-tasks broker run sqs_worker:broker` and beat with `papilio-tasks scheduler beat sqs_worker:scheduler`. Beat sends `close_day` to the FIFO queue at 02:00 Tehran time. Use `Interval(seconds)` for fixed intervals or `ScheduleRouter.add()` for calls with arguments. [Scheduler guide](schedulers.md)

Both adapters send retries and beat publications directly to SQS. A FIFO retry keeps the original task ID and message group and uses a deduplication ID derived from the attempt. A later retry joins the group in publish order. Use `SmartRetryMiddleware(schedule_source=...)` for per-task FIFO delays. [Amazon SQS FIFO delivery](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-understanding-logic.html) · [SQS message timers](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-message-timers.html) · [Scheduled retry guide](middlewares.md#delay-the-next-attempt)
