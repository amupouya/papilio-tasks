# Redis brokers

Install the Redis extra from the checkout and set `PAPILIO_REDIS_URL` to a standalone Redis server in the worker and producer environments.

```bash
python -m pip install '.[taskiq-redis]'
```

Declare the feature's tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.redis import RedisRouter

billing = RedisRouter()


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)
```

Create the shared application configuration in `redis_app.py`. The native factory receives `queue_name` and returns a fresh broker configured for that destination.

```python
from functools import partial
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.redis import RedisApp, RedisStreamBroker

factory = partial(RedisStreamBroker, environ["PAPILIO_REDIS_URL"], consumer_id="0")
redis = RedisApp(queue="papilio-billing", broker_factory=factory)
redis.include_router(billing)
```

Expose a worker in `redis_worker.py`.

```python
from redis_app import redis

broker = redis.worker()
```

Send the task from `send_redis.py`.

```python
from asyncio import run

from billing_tasks import invoice
from redis_app import redis


async def main() -> None:
    async with redis.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Start `taskiq worker redis_worker:broker --workers 1`, then run `python send_redis.py`. The worker prints `Issued INV-42`.

## Configure routing and delivery

Set a destination on `RedisRouter(queue="billing")` or on a task with `@billing.task(queue="priority")`. A task setting takes precedence over its router and the application default. `redis.worker(queue="priority")` creates a worker for that destination. A native `RedisStreamBroker` factory can configure `additional_streams`; the worker then registers the tasks for those streams too.

In a long-running sender, enter `redis.producer()` once during application startup. `send()` uses the same native broker across requests. Finish outstanding sends before exiting the context. For native per-send options such as a custom task ID or labels, use `producer.kicker(invoice)` within that context. Each destination used for an override needs a worker with that task registered.

| Native broker | Delivery behavior |
| --- | --- |
| `ListQueueBroker` | Queues work in a Redis list. A worker removes each message when it reads it. |
| `PubSubBroker` | Broadcasts to workers currently subscribed to the channel. Start subscribers before publishing. |
| `RedisStreamBroker` | Uses stream consumer groups and supports delivery acknowledgements. `consumer_id="0"` starts a new group at the beginning of the stream. |

Native factory options control Redis connections, stream retention, consumer groups and other transport settings. Use the same Redis destination type on the producer and its workers. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)

## Schedule and retry Redis tasks

Add a recurring task to `billing_tasks.py` and use the same `billing` router from the quickstart.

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

Configure the worker and beat from the shared app.

```python
# redis_worker.py
from redis_app import redis

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

broker = redis.worker().with_middlewares(SimpleRetryMiddleware())
scheduler = Scheduler(redis.worker())
```

Run `papilio-tasks broker run redis_worker:broker` and `papilio-tasks scheduler beat redis_worker:scheduler` in separate processes. Beat sends `close_day` to the billing queue at 02:00 Tehran time. `await producer.send(close_day)` inside `redis.producer()` sends the same task on demand. A task may declare `Interval(seconds)` in place of `Cron`; use `ScheduleRouter.add()` when a scheduled call needs arguments. Beat reads the registrations on the broker passed to `Scheduler`, so select the corresponding queues or Streams. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors)

## Use Redis Cluster or Sentinel

Keep the router and worker setup from the example. Choose a factory for the deployment.

| Deployment | Broker classes in `papilio_tasks.taskiq.brokers.redis` |
| --- | --- |
| Redis Cluster | `ListQueueClusterBroker`, `RedisStreamClusterBroker` |
| Redis Sentinel | `ListQueueSentinelBroker`, `PubSubSentinelBroker`, `RedisStreamSentinelBroker` |

For Cluster, pass a reachable seed URL. The client discovers the nodes serving each key. If one Streams worker reads several streams, use a shared hash tag in their names, such as `{billing}:jobs` and `{billing}:priority`. `RedisApp.worker()` raises `ValueError` if its streams span multiple slots. [Redis Cluster multi-key operations](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/)

```python
from functools import partial

from papilio_tasks.taskiq.brokers.redis import RedisApp, RedisStreamClusterBroker

factory = partial(
    RedisStreamClusterBroker,
    "redis://127.0.0.1:7000",
    additional_streams={"{billing}:priority": ">"},
)
redis = RedisApp(queue="{billing}:jobs", broker_factory=factory)
```

For Sentinel, pass the discovery endpoints and the monitored primary's service name. The native adapter acquires a client for the current primary as it publishes or listens. Both the worker and the producer close their discovery clients on shutdown. [Redis Sentinel client discovery](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)

```python
from functools import partial

from papilio_tasks.taskiq.brokers.redis import ListQueueSentinelBroker, RedisApp

endpoints = [("127.0.0.1", 26379)]
factory = partial(ListQueueSentinelBroker, endpoints, "billing")
redis = RedisApp(queue="billing", broker_factory=factory)
```

Acknowledgement removes a stream entry from the consumer group's pending list. Taskiq's acknowledgement policy controls when it happens. The Cluster and Sentinel adapters read new entries by default. Recovery of pending entries requires a consumer configured to process those entries. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)
