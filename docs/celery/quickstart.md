# Celery quickstart with feature modules

Billing owns its calculation and its queue. Reporting owns its presentation task, periodic refresh, and queue. The startup module includes both routers. The same application targets a worker, a sender, or Beat.

## Install and configure Redis

Use Python 3.11–3.14 and a running Redis instance. The example uses its Redis lists for delivery and Redis storage for task results.

```bash
python -m pip install 'papilio-tasks[celery-cli,celery-redis-list]==4.1.2'
export CELERY_REDIS_URL=redis://127.0.0.1:6379/0
```

Set `CELERY_REDIS_URL` in each terminal, or provide it through the application's environment.

## Declare tasks in the feature modules

Save as `billing.py`.

```python
from papilio_tasks.celery.brokers.redis_list import RedisListRouter

router = RedisListRouter(queue="billing")


@router.task()
def total_cents(unit_cents: int, quantity: int) -> int:
    return unit_cents * quantity
```

Save as `reporting.py`.

```python
from papilio_tasks.celery.brokers.redis_list import RedisListRouter
from papilio_tasks.celery.schedules import Periodic

router = RedisListRouter(queue="reporting")


@router.task()
def format_total(cents: int) -> str:
    return f"Invoice total: {cents} cents"


@router.task(schedule=Periodic(5, args=("daily",)))
def refresh(report_name: str) -> str:
    return f"Refreshed {report_name} report"
```

Compose the two routers in `jobs.py`. The startup module owns the Redis connection settings. Feature modules can be imported without opening a connection.

Save as `jobs.py`.

```python
from os import environ

from papilio_tasks.celery.brokers.redis_list import RedisListApp

import billing
import reporting

redis_url = environ["CELERY_REDIS_URL"]
app = RedisListApp(redis_url, backend=redis_url)
app.include_router(billing.router)
app.include_router(reporting.router)
```

Native Celery settings can be passed at app creation. For example,
`RedisListApp(redis_url, task_acks_late=True, worker_prefetch_multiplier=1)`
configures acknowledgements and prefetch without a separate config file.
Transport-specific values still go in `broker_transport_options`.

## Run a worker and send a workflow

From the folder containing `jobs.py`, start a worker that consumes both queues.

```bash
papilio-celery worker run jobs:app --pool=solo -Q billing,reporting --loglevel=INFO
```

Use Celery Canvas to calculate the invoice on `billing`, then pass its result to a task on `reporting`.

Save as `send.py`.

```python
from papilio_tasks.celery.canvas import chain

from billing import total_cents
from jobs import app
from reporting import format_total


def main() -> None:
    with app:
        workflow = chain(total_cents.s(125, 3), format_total.s())
        result = workflow.apply_async()
        print(result.get(timeout=10))


if __name__ == "__main__":
    main()
```

Once the worker reports that it is ready, run the sender in a second terminal.

```console
$ python send.py
Invoice total: 375 cents
```

Use `total_cents.delay(125, 3)` for a single task. To choose another destination for one send, pass `queue=` to its native `apply_async()` call.

Celery Canvas passes the first task's return value to the next task in a chain. Groups run several tasks, and a chord calls its callback after the entire header completes. For a chord, choose a backend that supports chords and store the results of its header tasks. [Celery Canvas](https://docs.celeryq.dev/en/stable/userguide/canvas.html)

## Run Beat for feature schedules

Keep the worker running and start one Beat process for this application.

```bash
papilio-celery scheduler beat jobs:app --max-interval=2 --loglevel=INFO
```

Beat sends `reporting.refresh` about every five seconds. The worker consumes it on the reporting queue and logs the successful result `Refreshed daily report`.

## Inspect the worker

```bash
papilio-celery native -A jobs:app inspect registered --json
```

The JSON response lists the registered task names for the running worker, including `billing.total_cents` and `reporting.refresh`. Redis and RabbitMQ support this remote inspection. Transport features vary with the broker. [Celery broker support matrix](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html)

## Recover from a lost worker process

Use the native Celery task options in `@router.task()` for jobs that can safely run again.

- On RabbitMQ, `acks_late=True` and `reject_on_worker_lost=True` allow requeueing the original message when the prefork child exits. Its task ID stays the same and AMQP marks the delivery as a redelivery.
- `retry_on_worker_lost=True` asks the surviving worker to publish another attempt. Set `max_retries` and `default_retry_delay` for this policy. The retry uses the same task ID and increments `request.retries`.

Both policies concern the loss of a pool child in this setup. Keep task effects safe to repeat across delivery attempts. [Celery worker-loss configuration](https://docs.celeryq.dev/en/stable/userguide/configuration.html#task-reject-on-worker-lost)

After a whole Redis worker exits abruptly, Kombu retains a late-acknowledged delivery in Redis. A replacement worker restores the message after the visibility timeout, and the successful acknowledgement removes the outstanding delivery. Set the timeout consistently in the application and its broker and result-backend transport options. [Celery Redis visibility timeout](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/redis.html#visibility-timeout)

## Choose a broker and result backend

Install the extra for your transport and import its app and router from the matching module under `papilio_tasks.celery.brokers`.

| Transport | Extra | Module | App and router |
| --- | --- | --- | --- |
| RabbitMQ | `celery-rabbit` | `rabbit` | `RabbitApp`, `RabbitRouter` |
| Redis Lists | `celery-redis-list` | `redis_list` | `RedisListApp`, `RedisListRouter` |
| Amazon SQS | `celery-sqs` | `sqs` | `SQSApp`, `SQSRouter` |
| PostgreSQL PGMQ | `celery-pgmq` | `pgmq` | `PGMQApp`, `PGMQRouter` |
| Confluent Kafka (experimental) | `celery-confluent` | `confluent` | `ConfluentApp`, `ConfluentRouter` |
| Google Cloud Pub/Sub (experimental) | `celery-gcpubsub` | `gcpubsub` | `PubSubApp`, `PubSubRouter` |
| ZooKeeper (experimental) | `celery-zookeeper` | `zookeeper` | `ZooKeeperApp`, `ZooKeeperRouter` |
| Azure Storage Queues (experimental) | `celery-azure-storage-queues` | `azure_storage_queues` | `AzureStorageQueuesApp`, `AzureStorageQueuesRouter` |
| In-process memory | `celery-memory` | `memory` | `InMemoryApp`, `InMemoryRouter` |

Use the memory transport for in-process examples and tests. The worker and sender need a transport that can deliver across processes when started from separate terminals. Install Google Cloud Pub/Sub in a separate environment from Taskiq YDB because their upstream protobuf requirements conflict.

The app's broker URL controls delivery. Its `backend=` setting controls where results are stored. Use Redis for the example's Canvas workflow. `celery-results-sqlalchemy` enables database results, and `celery-results-s3` enables S3 results. RabbitMQ's native `rpc://` backend holds replies for the originating client and has no chord support. [Celery result backend configuration](https://docs.celeryq.dev/en/stable/userguide/configuration.html#task-result-backend-settings) · [Celery chord requirements](https://docs.celeryq.dev/en/stable/userguide/canvas.html#chords)

[Broker configuration](brokers.md) · [Tasks, workflows, and results](tasks.md) · [Beat and RedBeat](scheduling.md) · [CLI and troubleshooting](cli.md)
