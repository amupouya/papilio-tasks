# PostgreSQL broker

Install the PostgreSQL extra from the checkout. Set `PAPILIO_POSTGRESQL_DSN` to a direct PostgreSQL connection or a pooler that preserves sessions for `LISTEN`.

```bash
python -m pip install '.[taskiq-postgresql]'
```

Declare the tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.postgresql import PostgreSQLRouter

billing = PostgreSQLRouter(channel="papilio_billing")


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


@billing.task(channel="papilio_priority")
async def retry(invoice_id: str) -> None:
    print(f"Retried {invoice_id}", flush=True)
```

Compose the application in `pg_app.py`. The two channels share a message table. Set `run_migrations=True` for this example to create the table and index in a development database.

```python
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.postgresql import PostgreSQLApp, PostgresqlBroker

dsn = environ["PAPILIO_POSTGRESQL_DSN"]


def broker_factory(channel: str) -> PostgresqlBroker:
    return PostgresqlBroker(
        dsn,
        channel_name=channel,
        table_name="papilio_jobs",
        pool_kwargs={"min_size": 0, "max_size": 3},
        run_migrations=True,
    )


postgres = PostgreSQLApp(channel="papilio_billing", broker_factory=broker_factory)
postgres.include_router(billing)
```

Expose the workers in `pg_worker.py`.

```python
from pg_app import postgres

billing = postgres.worker()
priority = postgres.worker(channel="papilio_priority")
```

Start `taskiq worker pg_worker:billing --workers 1` and `taskiq worker pg_worker:priority --workers 1` in separate terminals. Put the sender in `send_pg.py`.

```python
from asyncio import run

from billing_tasks import invoice, retry
from pg_app import postgres


async def main() -> None:
    async with postgres.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")
        await producer.kicker(retry).with_labels(delay=2).kiq(invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_pg.py`. The billing worker prints `Issued INV-42`. The priority worker prints `Retried INV-42` once the delay has elapsed and the broker polls for due rows.

## Channels and connection ownership

A task's channel overrides the router channel, which overrides the app default. A worker consumes one channel. Replicas use the same channel and table. The factory creates a fresh broker for the selected channel and can choose a different table, database or native configuration for each channel.

A long-running sender enters `postgres.producer()` once during its lifespan. The scope owns one native broker per registered channel and reuses it across sends. The native adapter opens a query pool and a separate `LISTEN` session for each broker. The Papilio broker forwards `pool_kwargs` to the asyncpg pool and defaults to `min_size=0` and `max_size=5`. Count the listener separately when budgeting connections across channels and process replicas. [PostgreSQL LISTEN](https://www.postgresql.org/docs/17/sql-listen.html)

## Schema and delivery

The native adapter validates the table on startup. In deployments with managed migrations, apply the schema using the native migration tool and leave `run_migrations` at its default of `False`. Use the same table and channel configuration in the publisher and the workers. [Taskiq PostgreSQL adapter](https://github.com/z22092/taskiq-postgresql)

A send stores a row using the broker's own pool and transaction. Immediate work wakes listeners with `NOTIFY`, and polling picks up pending rows after startup, a missed notification or a delay. A worker atomically deletes the row when it claims the task. This is at-most-once delivery. A crash after claim can lose the task, and the task's acknowledgement has no remaining row to delete. [PostgreSQL NOTIFY](https://www.postgresql.org/docs/17/sql-notify.html)

Use the independent `taskiq-postgres-schedule` extra to [store Taskiq schedules in PostgreSQL](schedulers.md#persist-schedules-in-postgresql).

Use the `taskiq-postgresql` extra to [store PostgreSQL results and progress](results.md#store-results-in-postgresql) in a separate table.

## Schedule and retry PostgreSQL tasks

Add this task to `billing_tasks.py` on the same `billing` router.

```python
from papilio_tasks.taskiq import Cron, Retry


@billing.task(
    name="billing.close_day",
    channel="papilio_priority",
    schedule=Cron("0 2 * * *", offset="Asia/Tehran"),
    retry=Retry(2, on=(TimeoutError,)),
    labels={"feature": "billing"},
)
async def close_day() -> None:
    print("Closed billing day", flush=True)
```

Configure the priority worker and its scheduler in `pg_worker.py`.

```python
from pg_app import postgres

from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

priority = postgres.worker(channel="papilio_priority").with_middlewares(
    SmartRetryMiddleware(default_delay=5)
)
scheduler = Scheduler(postgres.worker(channel="papilio_priority"))
```

Run the priority worker with `papilio-tasks broker run pg_worker:priority --workers 1` and beat with `papilio-tasks scheduler beat pg_worker:scheduler`. Beat publishes `close_day` on `papilio_priority` at 02:00 Tehran time. Create a scheduler for each channel that carries recurring work. Use `Interval(seconds)` for fixed intervals or `ScheduleRouter.add()` for calls with arguments. The worker stores a delayed retry on the same channel under the original task ID. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#delay-the-next-attempt)
