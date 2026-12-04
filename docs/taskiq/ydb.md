# YDB broker

Install the extra from the checkout. Set `PAPILIO_YDB_ENDPOINT` and `PAPILIO_YDB_DATABASE`. For a local YDB container, use `grpc://localhost:2136` and `/local`. Provide credentials and TLS settings through `DriverConfig` for the target database. [Running YDB locally](https://ydb.tech/docs/en/reference/docker/start)

```bash
python -m pip install '.[taskiq-ydb]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.ydb import YdbRouter

billing = YdbRouter(topic_path="papilio_billing")


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


@billing.task(topic_path="papilio_priority")
async def retry(invoice_id: str) -> None:
    print(f"Retried {invoice_id}", flush=True)
```

Compose the application in `ydb_app.py`.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.ydb import DriverConfig, YdbApp, YdbBroker

config = DriverConfig(environ["PAPILIO_YDB_ENDPOINT"], environ["PAPILIO_YDB_DATABASE"])


def broker_factory(topics: tuple[str, ...]) -> YdbBroker:
    return YdbBroker(config, topic_path=topics[0], topic_paths=topics[1:])


ydb = YdbApp(topic_path="papilio_billing", broker_factory=broker_factory)
ydb.include_router(billing)
```

Expose the worker in `ydb_worker.py`.

```python
from ydb_app import ydb

broker = ydb.worker()
```

Start `taskiq worker ydb_worker:broker --workers 1`. Put the sender in `send_ydb.py`.

```python
from asyncio import run

from billing_tasks import invoice, retry
from ydb_app import ydb


async def main() -> None:
    async with ydb.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")
        await producer.send(retry, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_ydb.py`. The worker prints `Issued INV-42` and `Retried INV-42`. The topics are independent, so either line may appear first.

## Topics and connection ownership

A task's topic overrides its router's topic, which overrides the app topic. The worker subscribes to all registered topics by default. Use `ydb.worker(topics="papilio_priority")` for a dedicated worker or pass a sequence to choose several topics. YDB assigns partitions among workers that share a consumer.

The app gives the selected topics to the broker factory. The factory can choose the driver configuration, consumer and connection limits. The broker creates missing topics with its consumer by default. Set `declare=False` for provisioned topics. Configure retention, partitions and the selected consumer when provisioning them. A worker checks that its consumer exists on each topic before it starts receiving. [YDB topic configuration](https://ydb.tech/docs/en/concepts/datamodel/topic)

Enter `ydb.producer()` once during the sending process's lifespan. It opens one YDB driver for the selected topics and reuses a bounded writer each time a topic is used. Each send waits for the server to acknowledge the write. A timeout leaves the outcome uncertain, so use idempotent handlers if the sender may retry.

Use the same extra to [store Taskiq schedules](schedulers.md#persist-schedules-in-ydb) and [results](results.md#store-results-in-ydb) in YDB tables.

## Schedule and retry YDB tasks

Add a recurring task to `billing_tasks.py`. Use `topic_path=` on the task to send it to a different topic.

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

In `ydb_worker.py`, use the existing application to build both entrypoints. With all topics selected, one beat sends the inline schedules for every included router. A dedicated beat can use `Scheduler(ydb.worker(topics="papilio_priority"))` to include only that topic's inline schedules.

```python
from ydb_app import ydb

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

broker = ydb.worker().with_middlewares(SimpleRetryMiddleware())
scheduler = Scheduler(ydb.worker())
```

Run `papilio-tasks broker run ydb_worker:broker --workers 1` and `papilio-tasks scheduler beat ydb_worker:scheduler` in separate processes. The worker retries matching failures immediately on the same topic.

For delayed retries, use `SmartRetryMiddleware(default_delay=5, schedule_source=writer)` with a `YdbScheduleSource`. The pinned Python topic writer API sends immediately. The worker can instead save delayed attempts in a YDB schedule table for beat to publish when due. Open and close the writer with the worker's lifecycle and supply a separate source instance for reading that table in beat.

```python
# ydb_worker.py
from taskiq import TaskiqEvents, TaskiqState
from ydb_app import config, ydb

from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler
from papilio_tasks.taskiq.schedulers.sources.ydb import YdbScheduleSource

writer = YdbScheduleSource(config, table_name="papilio_retries")
reader = YdbScheduleSource(config, table_name="papilio_retries")
retry = SmartRetryMiddleware(default_delay=5, schedule_source=writer)
broker = ydb.worker().with_middlewares(retry)
scheduler = Scheduler(ydb.worker(), sources=[reader])


@broker.on_event(TaskiqEvents.WORKER_STARTUP)
async def start_writer(_state: TaskiqState) -> None:
    await writer.startup()


@broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
async def stop_writer(_state: TaskiqState) -> None:
    await writer.shutdown()
```

Choose a beat broker that can publish to every topic used by the shared schedule table. Run beat with `--update-interval 5` to refresh the source every five seconds. Each retry keeps its task ID and topic. [Scheduler guide](schedulers.md#persist-schedules-in-ydb) · [Retry middleware guide](middlewares.md#delay-the-next-attempt)

## Delivery and compatibility

The default consumer is `taskiq_consumer`, and the broker uses the Taskiq YDB payload and metadata format. Preserve the existing topic and consumer names when continuing an existing subscription. The consumer resumes at its committed offset.

Like the native Taskiq YDB adapter, the broker submits the message's offset for commit before handing it to the worker. A worker failure after the offset commits can lose the task. If the buffered commit fails to reach the server, the message can be delivered again. [Taskiq YDB adapter](https://github.com/danfimov/taskiq-ydb)
