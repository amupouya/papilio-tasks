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

## Delivery and compatibility

The default consumer is `taskiq_consumer`, and the broker uses the Taskiq YDB payload and metadata format. Preserve the existing topic and consumer names when continuing an existing subscription. The consumer resumes at its committed offset.

Like the native Taskiq YDB adapter, the broker submits the message's offset for commit before handing it to the worker. A worker failure after the offset commits can lose the task. If the buffered commit fails to reach the server, the message can be delivered again. [Taskiq YDB adapter](https://github.com/danfimov/taskiq-ydb)
