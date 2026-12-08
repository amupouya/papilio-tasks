# Taskiq result backends

A broker transports tasks. Its worker records the execution outcome through the configured result backend. A producer can retain the returned task ID and a separate application can read the stored result with `open_results()`. [Taskiq result backend contract](https://taskiq-python.github.io/extending-taskiq/result-backend.html)

Use the [Redis tutorial](quickstart.md#run-the-worker-and-send-a-job) to wait for a result in the sender. Use the example below when your application needs to retrieve the result later by ID, for example in a status endpoint.

## Send through RabbitMQ and store results in Redis

Install the extra for each service. Set `PAPILIO_RABBITMQ_URL` and `PAPILIO_REDIS_URL` to the running services.

```bash
python -m pip install 'papilio-tasks[taskiq-rabbit,taskiq-redis]'
```

```python
# billing.py
import asyncio
from os import environ

from papilio_tasks.taskiq.brokers.rabbit import (
    AioPikaBroker,
    Exchange,
    Queue,
    RabbitApp,
    RabbitRouter,
)
from papilio_tasks.taskiq.results.reader import open_results
from papilio_tasks.taskiq.results.redis import RedisAsyncResultBackend


def result_backend() -> RedisAsyncResultBackend[object]:
    return RedisAsyncResultBackend(
        environ["PAPILIO_REDIS_URL"], prefix_str="billing-results", result_ex_time=300
    )


def broker_factory(url: str, exchange: Exchange, queues: list[Queue]) -> AioPikaBroker:
    broker = AioPikaBroker(url, exchange=exchange, task_queues=queues)
    return broker.with_result_backend(result_backend())


billing = RabbitRouter()


@billing.task(name="billing.invoice")
async def invoice(value: int) -> int:
    return value


app = RabbitApp(
    environ["PAPILIO_RABBITMQ_URL"],
    exchange="billing",
    queue="billing",
    broker_factory=broker_factory,
)
app.include_router(billing)
worker = app.create_broker()


async def submit_invoice() -> str:
    async with app.producer() as producer:
        job = await producer.send(invoice, value=42)
        return job.task_id


async def read_invoice(task_id: str) -> int:
    async with open_results(result_backend) as reader:
        task = reader.task(task_id, return_type=int)
        result = await task.wait_result(timeout=5)
        return result.raise_for_error().return_value


async def main() -> None:
    task_id = await submit_invoice()
    print(f"Submitted {task_id}")
    print(await read_invoice(task_id))


if __name__ == "__main__":
    asyncio.run(main())
```

Start the worker, then open a second terminal and run the script.

```bash
papilio-tasks broker run billing:worker --workers 1
```

```bash
python billing.py
```

The sender prints the submitted task ID followed by `42`. The producer closes before `read_invoice()` runs. The reader connects only to Redis and can use the same ID in a separate process.

In a long-running application, enter the producer and reader contexts during startup and reuse them across requests. Each scope owns its own backend instance. Use the same Redis destination, key prefix and serializer in both the worker and reader. Use `ResultReader(backend)` when the caller already manages that backend's lifetime.

## Readiness, failure and retention

- `task.is_ready()` checks whether a result is available. It becomes false after expiry or removal. `get_result()` fetches without waiting and raises Taskiq's `ResultGetError` when the result is missing.
- `task.wait_result(timeout=5)` on a reader includes polling and the final fetch in its deadline. It raises Taskiq's `TaskiqResultTimeoutError` on expiry. The timeout bounds the reader's wait. The worker continues its execution independently.
- A failed task can have a stored result. Check `result.is_err` or call `result.raise_for_error()` to raise its stored exception.
- Redis accepts `result_ex_time=` in seconds or `result_px_time=` in milliseconds. Use `keep_results=False` for consume-on-read results.

## Store results in NATS Object Store

Install `taskiq-nats` and use a server with JetStream enabled. The result backend uses the native Taskiq object names and serialized records. In the [NATS broker example](nats.md), use this broker factory with `NatsApp`.

```python
from os import environ

from papilio_tasks.taskiq.brokers.nats import PullBasedJetStreamBroker
from papilio_tasks.taskiq.results.nats import (
    NATSObjectStoreResultBackend,
    ObjectStoreConfig,
)

nats_url = environ["PAPILIO_NATS_URL"]


def result_backend() -> NATSObjectStoreResultBackend[object]:
    bucket = ObjectStoreConfig(bucket="billing_results", ttl=300)
    return NATSObjectStoreResultBackend(
        nats_url, bucket_config=bucket, connect_timeout=3
    )


def broker_factory(*, subject: str) -> PullBasedJetStreamBroker:
    broker = PullBasedJetStreamBroker(
        nats_url, subject=subject, stream_name="papilio_jobs"
    )
    return broker.with_result_backend(result_backend())
```

Pass the same result backend factory to `open_results(result_backend)` in the reader application. The backend applies `bucket_config` when creating the Object Store. An existing bucket keeps its server-side configuration. Set `ttl` in seconds to expire results and progress. Set `keep_results=False` to delete a result after fetching it. Readiness checks use object metadata. Call `await task.get_progress()` to read recorded progress or get `None` if it is absent. [Taskiq NATS adapter](https://github.com/taskiq-python/taskiq-nats)

## Store results in Amazon S3

Select either adapter independently of the broker. Both use the native Taskiq record format and store objects under the configured `base_path`. Configure AWS credentials for both the worker and reader. Pass `endpoint_url` for an S3-compatible service.

### Capo

Install `taskiq-sqs`. Use `is_declare=False` for a bucket managed by infrastructure or `is_declare=True` to let the backend create it. Set `aws_region_name` when the deployment uses a specific region.

```python
from papilio_tasks.taskiq.results.s3.capo import S3Bucket, S3ResultBackend


def result_backend() -> S3ResultBackend[object]:
    bucket = S3Bucket(name="billing-results", is_declare=False)
    return S3ResultBackend(bucket, base_path="billing/results")
```

### aiobotocore

Install `taskiq-aio-sqs` and provision the bucket before starting the worker. Set `region_name` when the deployment uses a specific region.

```python
from papilio_tasks.taskiq.results.s3.aio import S3ResultBackend


def result_backend() -> S3ResultBackend[object]:
    return S3ResultBackend("billing-results", base_path="billing/results")
```

Call `broker.with_result_backend(result_backend())` in the broker factory and pass `result_backend` to `open_results()` in the reader application. Use the same bucket, prefix and serializer in both processes. Reading leaves the stored result in place. Configure an S3 Lifecycle expiration rule for the prefix to remove old results. [Capo adapter](https://taskiq-python.github.io/taskiq-sqs/), [aiobotocore adapter](https://github.com/vonsteer/taskiq-aio-sqs), [S3 Lifecycle expiration](https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html)

## Store results in PostgreSQL

Install `taskiq-postgresql` and set `PAPILIO_POSTGRESQL_DSN`. This extra includes asyncpg. Each result backend owns a query pool with `min_size=0` and `max_size=5` by default. Override either with the asyncpg pool options.

```bash
python -m pip install 'papilio-tasks[taskiq-postgresql]'
```

```python
from os import environ

from papilio_tasks.taskiq.results.postgresql import PostgresqlResultBackend
from papilio_tasks.taskiq.results.reader import open_results


def result_backend() -> PostgresqlResultBackend[object]:
    return PostgresqlResultBackend(
        environ["PAPILIO_POSTGRESQL_DSN"],
        table_name="billing_results",
        run_migrations=True,
    )


async def read_invoice(task_id: str) -> int:
    async with open_results(result_backend) as reader:
        task = reader.task(task_id, return_type=int)
        result = await task.wait_result(timeout=5)
        return result.raise_for_error().return_value
```

Attach `result_backend()` with `broker.with_result_backend(...)` in the worker's broker factory. Use `run_migrations=True` to prepare a development table. For managed deployments, apply the upstream migration first and leave `run_migrations=False` on workers and readers. Use the same table, task ID column type and serializer across processes. Taskiq's standard task IDs fit the default UUID column. Set `field_for_task_id="Text"` if your task ID generator produces arbitrary strings.

The backend writes progress and results to the same row. `await task.get_progress()` can return progress before `is_ready()` becomes true. Keep `store_progress=False` on writers while any reader still uses `taskiq-postgresql` 0.4.x. The native backend retains results by default. A reader with `keep_results=False` deletes a result row after fetching it, including its progress. Use `delete_by_date()` for scheduled cleanup. The default serializer uses pickle, so restrict writes to trusted workers. [Taskiq PostgreSQL 0.5.0](https://pypi.org/project/taskiq-postgresql/0.5.0/)

## Store results in YDB

Install `taskiq-ydb` and set `PAPILIO_YDB_ENDPOINT` and `PAPILIO_YDB_DATABASE`. For local YDB, use `grpc://localhost:2136` and `/local`.

```bash
python -m pip install 'papilio-tasks[taskiq-ydb]'
```

```python
from os import environ

from papilio_tasks.taskiq.results.reader import open_results
from papilio_tasks.taskiq.results.ydb import DriverConfig, YdbResultBackend

config = DriverConfig(environ["PAPILIO_YDB_ENDPOINT"], environ["PAPILIO_YDB_DATABASE"])


def result_backend() -> YdbResultBackend[object]:
    return YdbResultBackend(config, table_name="billing_results")


async def read_invoice(task_id: str) -> int:
    async with open_results(result_backend) as reader:
        task = reader.task(task_id, return_type=int)
        result = await task.wait_result(timeout=5)
        return result.raise_for_error().return_value
```

Attach `result_backend()` with `broker.with_result_backend(...)` in the worker's broker factory. The backend creates its table on startup by default. Set `declare=False` for a provisioned table with a `task_id` primary key and a `result` column of type `String`. Use the same table, key type and serializer for the worker and reader. The default key type is `PrimitiveType.UUID`. Set `table_primary_key_type=PrimitiveType.Utf8` for arbitrary string IDs. The default serializer uses pickle, so restrict writes to trusted workers. [Taskiq YDB adapter](https://github.com/danfimov/taskiq-ydb)

Each running backend owns its driver and query pool. Set `pool_size` to control simultaneous sessions and `query_timeout` to bound each read or write, including waits for a session. Reads leave the record in place. Manage result deletion through YDB. [YDB Python SDK](https://ydb.tech/docs/en/dev/example-app/python/)

## Available backends

| Backend | Public import | Extra |
| --- | --- | --- |
| InMemory and dummy | `papilio_tasks.taskiq.results.local` | `taskiq` |
| Standalone Redis, Cluster and Sentinel | `papilio_tasks.taskiq.results.redis` | `taskiq-redis` |
| NATS JetStream Object Store | `papilio_tasks.taskiq.results.nats` | `taskiq-nats` |
| Amazon S3 (Capo) | `papilio_tasks.taskiq.results.s3.capo` | `taskiq-sqs` |
| Amazon S3 (aiobotocore) | `papilio_tasks.taskiq.results.s3.aio` | `taskiq-aio-sqs` |
| PostgreSQL | `papilio_tasks.taskiq.results.postgresql` | `taskiq-postgresql` |
| YDB | `papilio_tasks.taskiq.results.ydb` | `taskiq-ydb` |

`InMemoryResultBackend(max_stored_results=100)` keeps results in the current process and evicts old entries when it reaches the limit. The `InMemoryBroker` already uses it by default. Use Dummy when callers only send tasks. Its readiness method always returns true and it discards execution outcomes. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)
