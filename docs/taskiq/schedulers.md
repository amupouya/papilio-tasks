# Taskiq schedulers

Put each feature's schedules beside its tasks. Taskiq dispatches due messages to the broker and a worker executes the registered tasks. Dishka dependencies are resolved by the worker when the task runs.

- [Declare a schedule with its task](#schedule-a-rabbitmq-task-where-it-is-declared) when the schedule is part of the feature.
- [Compose a ScheduleRouter](#compose-schedules) when you need several schedules for one task or need to pass arguments.
- [Persist and change schedules](#persist-a-schedule-from-an-application) when the application or its users can add, pause, or move them at runtime.

## Schedule a RabbitMQ task where it is declared

Run `python -m pip install 'papilio-tasks[taskiq-rabbit]'` and set `RABBITMQ_URL` to the URL of a running RabbitMQ instance. Save this example as `billing.py`.

```python
from os import environ

from papilio_tasks.taskiq import Cron, Interval
from papilio_tasks.taskiq.brokers.rabbit import RabbitApp, RabbitRouter

billing = RabbitRouter(queue="billing")


@billing.task(name="billing.close_day", schedule=Cron("* * * * *"))
async def close_day() -> None:
    print("Closed billing day", flush=True)


@billing.task(schedule=Interval(30))
async def refresh_rates() -> None:
    print("Refreshed rates", flush=True)


app = RabbitApp(environ["RABBITMQ_URL"], exchange="jobs", queue="billing")
app.include_router(billing)
broker = app.create_broker()
scheduler = app.create_scheduler()
```

Run the worker and beat in separate processes.

```bash
papilio-tasks broker run billing:broker
papilio-tasks scheduler beat billing:scheduler
```

With beat running, the worker prints both messages on the first tick. Beat then dispatches the cron task on each matching minute and the interval task every 30 seconds. Use `Cron(..., offset="Asia/Tehran")` to evaluate the expression in a local timezone. The same `close_day` callable can also be sent with `await producer.send(close_day)` inside `app.producer()`.

Pass optional Taskiq or application labels as `labels={...}`. `TaskOptions` types the common fields if you keep them in a dictionary. Use the router or task `queue` option to change the destination. `Scheduler` reads inline declarations on the broker you give it, so select the corresponding exchange and queues when constructing that broker. See the [middleware guide](middlewares.md#retry-selected-task-errors) for the `retry` option.

An inline schedule supplies no message arguments. Use `ScheduleRouter.add()` for calls with arguments or for additional schedules. The scheduler checks argument binding, cron field count and timezone, whole-second intervals and duplicate IDs during composition. An inline schedule ID is derived from the registered task name unless `schedule_id=` is explicit. Taskiq generates a new task ID for each dispatch. [Taskiq scheduling](https://taskiq-python.github.io/guide/scheduling-tasks.html)

Redis, NATS and Kafka routers support the same inline options. Include the destinations used by the scheduled tasks when creating their sending broker. [Redis scheduler example](redis.md#schedule-and-retry-redis-tasks) · [NATS scheduler example](nats.md#schedule-and-retry-nats-tasks) · [Kafka scheduler example](kafka.md#schedule-and-retry-kafka-tasks)

SQS supports inline schedules on Standard and FIFO queues. For ZeroMQ, use `app.create_scheduler()` to create a beat publisher that waits for the worker subscription. [SQS scheduler example](sqs.md#schedule-and-retry-sqs-tasks) · [ZeroMQ scheduler example](zmq.md#schedule-and-retry-zeromq-tasks)

For PostgreSQL, select the channel when creating the broker for beat. [PostgreSQL scheduler example](postgresql.md#schedule-and-retry-postgresql-tasks)

For YDB, one beat broker can send to multiple topics. Use `topics=` when building the broker to select its topics and their inline schedules. Store delayed retries with the YDB schedule source. [YDB scheduler example](ydb.md#schedule-and-retry-ydb-tasks)

For Azure Service Bus, use `bus.create_scheduler()` to publish scheduled tasks to the included queues and topics from one beat process. [Service Bus scheduler example](service-bus.md#schedule-and-retry-service-bus-tasks)

For InMemory, use `app.create_scheduler()` to execute schedules in the beat process itself. [InMemory scheduler example](brokers.md#schedule-and-retry-local-tasks)

Build the scheduler once per process after including the task routers. Inline schedules are prepared during construction. Each call to `schedule()` writes a new record using the broker's existing registration. Repeated calls reuse task identity metadata while checking for changes in the native registry. Reading or modifying a persisted schedule works through its ID.

## Compose schedules

Install the `taskiq` extra for native and modular schedules. The example uses `taskiq-redis` and a running Redis instance for delivery.

```bash
python -m pip install 'papilio-tasks[taskiq-redis]'
```

```python
# billing.py
from papilio_tasks.taskiq.brokers.redis import RedisRouter
from papilio_tasks.taskiq.schedulers.composition import Cron, ScheduleRouter

tasks = RedisRouter(queue="billing")
schedules = ScheduleRouter()


@tasks.task
async def invoice(customer: str) -> None:
    print(f"Invoice for {customer}", flush=True)


schedules.add(
    invoice,
    Cron("30 9 * * 1-5", offset="Asia/Tehran", schedule_id="billing:weekday"),
    customer="Ava",
)
```

```python
# billing_jobs.py
from functools import partial
from os import environ

from papilio_tasks.taskiq.brokers.redis import ListQueueBroker, RedisApp

import billing

redis_url = environ.get("PAPILIO_REDIS_URL", "redis://127.0.0.1:6379/0")
app = RedisApp(queue="billing", broker_factory=partial(ListQueueBroker, redis_url))
app.include_router(billing.tasks)

broker = app.create_broker()
scheduler = app.create_scheduler()
scheduler.include_router(billing.schedules)
```

Run the worker and scheduler in separate processes.

```bash
papilio-tasks broker run billing_jobs:broker
papilio-tasks scheduler beat billing_jobs:scheduler
```

Construct a separate broker for the scheduler process. Its registrations and routing labels determine which tasks it can dispatch. For a broker scoped to a queue, exchange or channel, select the scope that includes the scheduled tasks. Set `labels=True` to also read native Taskiq `schedule` labels on that broker.

Include each router once before startup. A missing or ambiguous task registration, a repeated router, or a duplicate router schedule ID raises `ValueError` without partially including the router.

## Choose a trigger

| Trigger | Behavior |
| --- | --- |
| `Cron("30 9 * * 1-5", offset="Asia/Tehran")` | Taskiq evaluates a five-field cron expression. It accepts a zone available to Python's `zoneinfo` or a fixed `timedelta` offset. The default is UTC. |
| `Interval(300)` | Taskiq dispatches on the first tick and then repeats every five minutes. Pass positive whole seconds or a whole-second `timedelta`. |
| `At(when)` | Taskiq dispatches when the given datetime is due. A naive datetime denotes UTC. A declaration is loaded again on scheduler restart. Use a persistent source for one-time jobs that should be removed after dispatch. |

Router declarations get a stable ID from the registered task name and the order of its implicit schedules. Assign `schedule_id=` when the ID must survive a reorder. Native labels accept explicit IDs too. Keep IDs unique across all sources used by a scheduler. Taskiq's native `--skip-first-run` option skips the current cron minute. Coordinate scheduler replicas at deployment level if each schedule should have a single dispatcher.

## Persist a schedule from an application

Use `ListRedisScheduleSource` for new standalone Redis deployments. `RedisScheduleSource` is available for existing key-based records and is deprecated upstream. Construct instances with the same Redis URL and prefix in the scheduler and the application writing schedules.

In `billing_jobs.py`, add this import to the other imports, then replace the scheduler definition and its `include_router()` call with the following configuration.

```python
from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource

schedule_prefix = "billing:schedules"
scheduler = app.create_scheduler(
    sources=[ListRedisScheduleSource(redis_url, prefix=schedule_prefix)],
)
scheduler.include_router(billing.schedules)
```

The Taskiq CLI starts and closes its sources. The application opens its own source to write schedules. Save this as `schedule_invoice.py`, beside `billing_jobs.py`.

```python
import asyncio
from datetime import UTC, datetime, timedelta

from billing_jobs import billing, redis_url, schedule_prefix, scheduler

from papilio_tasks.taskiq.schedulers.composition import At
from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource


async def schedule_invoice() -> str:
    store = ListRedisScheduleSource(redis_url, prefix=schedule_prefix)
    await store.startup()
    try:
        scheduled = await scheduler.schedule(
            store,
            billing.invoice,
            At(datetime.now(UTC) + timedelta(minutes=5)),
            customer="Ava",
        )
        return scheduled.schedule_id
    finally:
        await store.shutdown()


if __name__ == "__main__":
    print(asyncio.run(schedule_invoice()))
```

Run `python schedule_invoice.py` and keep the schedule ID it prints. The new job is due in five minutes. Run the worker and beat from the same directory if you want to see it execute. The stored schedule can also be created before those processes start.

```bash
papilio-tasks broker run billing_jobs:broker --workers 1
papilio-tasks scheduler beat billing_jobs:scheduler --update-interval 10
```

Beat reads the Redis source and sends the job when it becomes due. The worker prints `Invoice for Ava`.

Reuse the source across requests in a long-lived application. Call `await scheduled.unschedule()` or `await store.delete_schedule(schedule_id)` to delete a pending record. Use `scheduled.reschedule()` to change an existing trigger. The list source updates the stored record and its dispatch index together.

The list source reads one-time schedules for the current minute and can recover overdue records with its default `skip_past_schedules=False`. Use a source refresh interval shorter than one minute when polling for dynamic additions with `papilio-tasks scheduler beat billing_jobs:scheduler --update-interval 10`. Redis removes the one-time schedule record after the broker accepts the message. Task execution and retries are handled by the worker.

## Change a persisted schedule

With a Papilio Redis, NATS KV, PostgreSQL or YDB source, keep the handle returned by `schedule()` or recover it with `get_schedule()` after a restart. Use an open source that points to the same schedule storage as beat.

```python
from datetime import UTC, datetime, timedelta

from taskiq import ScheduleSource

from papilio_tasks.taskiq.schedulers import At, Scheduler


async def move_schedule(
    scheduler: Scheduler, store: ScheduleSource, schedule_id: str
) -> None:
    job = await scheduler.get_schedule(store, schedule_id)
    if job is None:
        return

    print(job.status, job.trigger)
    await job.pause()
    later = datetime.now(UTC) + timedelta(minutes=10)
    await job.reschedule(At(later))
    await job.resume()
```

Call `move_schedule(scheduler, store, schedule_id)` from the application that owns the open source. It reads the stored status and trigger, pauses dispatch, moves the job ten minutes into the future, and resumes it under the same ID. Leave it paused by skipping the final call if the job should stay inactive.

Use `await job.unschedule()` to delete the record. A change retains the schedule ID, registered task name, destination and arguments. If a record is changed or removed before a write, `ScheduleConflictError` from `papilio_tasks.taskiq.schedulers` tells the caller to read it again before retrying. An overdue one-time schedule can run on the next scheduler tick after resume. Each trigger on the same task has its own schedule ID and handle.

Use the Papilio source on both the writing application and beat. Beat skips paused records and checks stored revisions before enqueueing. A dispatch already admitted to the broker can still complete. Other sources retain their existing scheduling operations. [Taskiq scheduler and handle](https://taskiq-python.github.io/guide/scheduling-tasks.html)

A due one-time record on a Papilio-managed source becomes eligible again on the next source refresh if beat cannot confirm publication. After a confirmed send, beat retries failed cleanup without another send while that process remains active. Run one active beat per schedule namespace or coordinate beat instances in your deployment. A lost confirmation or a restart before cleanup can lead to redelivery.

## Choose Redis Cluster or Sentinel

The `taskiq-redis` extra also provides key-backed schedule sources for Cluster and Sentinel. Use the same connection settings, prefix and serializer in the scheduler and the writing application. Both sources use the native key format `{prefix}:{schedule_id}`. Use a separate prefix for the standalone list source, which stores its records in a different format.

```python
from papilio_tasks.taskiq.schedulers.sources.redis import (
    RedisClusterScheduleSource,
    RedisSentinelScheduleSource,
)

cluster_store = RedisClusterScheduleSource(
    "redis://redis-cluster:6379", prefix="billing-schedules"
)

sentinel_store = RedisSentinelScheduleSource(
    [("redis-sentinel", 26379)],
    master_name="billing",
    prefix="billing-schedules",
)
```

Pass the source for your deployment in `Scheduler(broker, sources=[store])`. Cluster scans the configured prefix on its primary nodes and reads records in batches across slots. Sentinel resolves the named primary for each operation and follows promotions. Both sources keep each management write within the record's key and check its revision before applying the change. Lookup and dispatch admission use the primary for that key. Cluster uses `GETEX` for that read, which requires Redis 6.2 or newer. The deprecated standalone `RedisScheduleSource` offers the same management API for existing key-based deployments. [Redis GETEX](https://redis.io/docs/latest/commands/getex/) · [Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)

## Persist schedules in NATS

Install `taskiq-nats` and use a server with JetStream enabled. The source opens the named KV bucket at startup and creates it with the native defaults when it is missing. To choose a replication factor, retention or history depth, provision the bucket with those settings before starting the scheduler.

```bash
python -m pip install 'papilio-tasks[taskiq-nats]'
```

In the application from the [NATS broker guide](nats.md), expose a scheduler in a separate module.

```python
# nats_scheduler.py
from os import environ

from nats_app import nats
from papilio_tasks.taskiq.schedulers.sources.nats import NATSKeyValueScheduleSource

store = NATSKeyValueScheduleSource(
    environ["PAPILIO_NATS_URL"],
    bucket_name="papilio_schedules",
    prefix="billing",
)
scheduler = nats.create_scheduler(sources=[store])
```

```bash
papilio-tasks scheduler beat nats_scheduler:scheduler
```

Run the worker from the NATS broker guide separately. The scheduler uses a publishing JetStream connection and leaves task consumption to the worker. Use a separate source instance with the same bucket, prefix and serializer in the application that writes with `scheduler.schedule()`. Start that instance once per application and close it at shutdown.

Each record uses the native key `{prefix}.{schedule_id}`. Use disjoint prefixes within a shared bucket and valid NATS KV key characters in custom IDs. The source reads the latest live revision, including when a bucket retains history. After dispatch, one-time cleanup removes the dispatched revision only. A replacement written while dispatch is in progress stays in the bucket. [NATS Key-Value storage](https://docs.nats.io/learn/key-value/)

## Persist schedules in PostgreSQL

Install `taskiq-postgres-schedule` alongside the extra for your task broker. This example uses the application from the [PostgreSQL broker guide](postgresql.md).

```bash
python -m pip install 'papilio-tasks[taskiq-postgres-schedule,taskiq-postgresql]'
```

```python
# pg_scheduler.py
from pg_app import dsn, postgres

from papilio_tasks.taskiq.schedulers.sources.postgresql import AsyncpgScheduleSource

store = AsyncpgScheduleSource(dsn, table_name="papilio_schedules")
scheduler = postgres.create_scheduler(sources=[store])
```

```bash
papilio-tasks scheduler beat pg_scheduler:scheduler
```

Run the PostgreSQL worker separately. Use the same schedule table for beat and the application calling `scheduler.schedule()` or `scheduler.get_schedule()`. The source keeps the native `taskiq-postgres` UUID keys and JSONB records. Omit the schedule ID to let Taskiq generate it or pass a UUID string through the trigger. Creating a schedule with an existing ID atomically replaces the stored schedule. Changes made through a handle compare the row version, so a concurrent replacement raises `ScheduleConflictError`. A paused schedule stays available by ID with its current trigger. Beat skips paused records and removes only the dispatched version of a one-time schedule. Existing tables support these operations without a schema migration. [PostgreSQL row versions](https://www.postgresql.org/docs/17/ddl-system-columns.html)

The source opens one asyncpg pool at startup and closes it at shutdown. Its default bounds are zero to five connections. Pass pool options such as `max_size=` to tune it, or pass `pool=` to reuse an open application pool that the caller owns. An existing schedule table is used as-is. On first startup the source creates the table if missing, so that connection needs permission to create tables in the selected schema. Pass `table_name="schema.schedules"` for a schema-qualified table. [Taskiq PostgreSQL schedule adapter](https://github.com/danfimov/taskiq-postgres)

## Persist schedules in YDB

Install `taskiq-ydb`. The [YDB broker guide](ydb.md) configures the driver and worker used in this example.

```bash
python -m pip install 'papilio-tasks[taskiq-ydb]'
```

```python
# ydb_scheduler.py
from ydb_app import config, ydb

from papilio_tasks.taskiq.schedulers.sources.ydb import YdbScheduleSource

store = YdbScheduleSource(config, table_name="papilio_schedules")
scheduler = ydb.create_scheduler(sources=[store])
```

```bash
papilio-tasks scheduler beat ydb_scheduler:scheduler
```

Run the YDB worker separately. Point the scheduler and the application calling `scheduler.schedule()` or `scheduler.get_schedule()` at the same database and table. Use a table populated by trusted applications because these records are pickled. The source keeps the upstream UUID keys and reads existing Taskiq records without a schema migration. Omit a schedule ID to let Taskiq generate one or use a UUID string. Creating a schedule with an existing ID replaces the record. Changes through a handle compare the stored revision, and one-time cleanup removes the version that beat dispatched. A paused schedule stays available by ID with its current trigger. [Taskiq YDB adapter](https://github.com/danfimov/taskiq-ydb)

Startup preserves pending records and creates the table if missing by default. Set `declare=False` to validate an existing table at startup. Use `app.create_scheduler(labels=True)` or include schedule routers to compose static declarations. Each writer and scheduler source owns one YDB driver and a query session pool. Set `pool_size=` to tune its session limit. [YDB Python SDK](https://ydb.tech/docs/en/dev/example-app/python/)

[Taskiq scheduling](https://taskiq-python.github.io/guide/scheduling-tasks.html) · [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis) · [Taskiq NATS adapter](https://github.com/taskiq-python/taskiq-nats)
