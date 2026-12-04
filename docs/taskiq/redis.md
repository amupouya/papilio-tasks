# Redis brokers

Install the Redis extra from a project checkout to use `RedisListApp` and `RedisStreamApp`. Set `PAPILIO_REDIS_URL` to a standalone Redis server in the worker and producer environments.

```bash
python -m pip install '.[taskiq-redis]'
```

Save the app and its first task in `redis_jobs.py`.

```python
from asyncio import run
from os import environ

from papilio_tasks.taskiq.brokers.redis_stream import RedisStreamApp, RedisStreamRouter

billing = RedisStreamRouter()


@billing.task(name="billing.invoice")
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


redis = RedisStreamApp(environ["PAPILIO_REDIS_URL"], queue="papilio-billing")
redis.include_router(billing)
broker = redis.create_broker()


async def main() -> None:
    async with redis.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Start `papilio-tasks broker run redis_jobs:broker --workers 1`, then run `python redis_jobs.py` from another terminal. The worker prints `Issued INV-42`. The explicit task name stays the same when the worker imports the module and the sender runs it as a script. Import `RedisListApp` and `RedisListRouter` from `papilio_tasks.taskiq.brokers.redis_list` for a Redis list. For a channel, import `RedisPubSubApp` and `RedisPubSubRouter` from `papilio_tasks.taskiq.brokers.redis_pubsub`.

## Configure routing and delivery

Set a destination on a broker's router, such as `RedisStreamRouter(queue="billing")`, or on a task with `@billing.task(queue="priority")`. A task setting takes precedence over its router and the application default. `redis.create_broker(queue="priority")` creates a worker for that destination. A native `RedisStreamBroker` factory can configure `additional_streams`; the worker then registers the tasks for those streams too.

In a long-running sender, enter `redis.producer()` once during application startup. `send()` uses the same native broker across requests. Finish outstanding sends before exiting the context. For native per-send options such as a custom task ID or labels, use `producer.kicker(invoice)` within that context. Each destination used for an override needs a worker with that task registered.

| Application | Native broker | Delivery behavior |
| --- | --- | --- |
| `RedisListApp` | `ListQueueBroker` | Queues work in a Redis list. A worker removes each message when it reads it. |
| `RedisPubSubApp` | `PubSubBroker` | Broadcasts to workers currently subscribed to the channel. Start subscribers before publishing. |
| `RedisStreamApp` | `RedisStreamBroker` | Uses stream consumer groups and supports delivery acknowledgements. `consumer_id="0"` starts a new group at the beginning of the stream. |

Pass `broker_factory=` to the corresponding app when the deployment needs options such as stream retention, consumer groups or custom connections. Use the same app type in the producer and worker processes. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)

## Schedule and retry Redis tasks

Add a recurring task to the `billing` router in `redis_jobs.py` before calling `include_router()`.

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
# In redis_jobs.py, after include_router()

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

broker = redis.create_broker().with_middlewares(SimpleRetryMiddleware())
scheduler = redis.create_scheduler()
```

Run `papilio-tasks broker run redis_jobs:broker` and `papilio-tasks scheduler beat redis_jobs:scheduler` in separate processes. Beat sends `close_day` to the billing queue at 02:00 Tehran time. `await producer.send(close_day)` inside `redis.producer()` sends the same task on demand. Use `Interval(seconds)` for a fixed cadence or `ScheduleRouter.add()` for scheduled calls with arguments. Pass `queue=` to `create_scheduler()` when beat serves a dedicated destination. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors)

## Use Redis Cluster or Sentinel

Keep the router and worker setup from the example. Choose a factory for the deployment.

| Deployment | Native broker classes |
| --- | --- |
| Redis Cluster | `ListQueueClusterBroker`, `RedisStreamClusterBroker` |
| Redis Sentinel | `ListQueueSentinelBroker`, `PubSubSentinelBroker`, `RedisStreamSentinelBroker` |

For Cluster, pass a reachable seed URL. The client discovers the nodes serving each key. If one Streams worker reads several streams, use a shared hash tag in their names, such as `{billing}:jobs` and `{billing}:priority`. `RedisStreamApp.create_broker()` raises `ValueError` if its streams span multiple slots. [Redis Cluster multi-key operations](https://redis.io/docs/latest/operate/oss_and_stack/management/scaling/)

```python
from functools import partial

from papilio_tasks.taskiq.brokers.redis_stream import (
    RedisStreamApp,
    RedisStreamClusterBroker,
)

factory = partial(
    RedisStreamClusterBroker,
    "redis://127.0.0.1:7000",
    additional_streams={"{billing}:priority": ">"},
)
redis = RedisStreamApp(queue="{billing}:jobs", broker_factory=factory)
```

For Sentinel, pass the discovery endpoints and the monitored primary's service name. The native adapter acquires a client for the current primary as it publishes or listens. Both the worker and the producer close their discovery clients on shutdown. [Redis Sentinel client discovery](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)

```python
from functools import partial

from papilio_tasks.taskiq.brokers.redis_list import (
    ListQueueSentinelBroker,
    RedisListApp,
)

endpoints = [("127.0.0.1", 26379)]
factory = partial(ListQueueSentinelBroker, endpoints, "billing")
redis = RedisListApp(queue="billing", broker_factory=factory)
```

Acknowledgement removes a stream entry from the consumer group's pending list. Taskiq's acknowledgement policy controls when it happens. The Cluster and Sentinel adapters read new entries by default. Recovery of pending entries requires a consumer configured to process those entries. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)
