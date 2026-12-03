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

In a long-running sender, enter `redis.producer()` once during application startup. `send()` uses the same native broker and connection pool across requests. Finish outstanding sends before exiting the context. For native per-send options such as a custom task ID or labels, use `producer.kicker(invoice)` within that context. Each destination used for an override needs a worker with that task registered.

| Native broker | Delivery behavior |
| --- | --- |
| `ListQueueBroker` | Queues work in a Redis list. A worker removes each message when it reads it. |
| `PubSubBroker` | Broadcasts to workers currently subscribed to the channel. Start subscribers before publishing. |
| `RedisStreamBroker` | Uses stream consumer groups and supports delivery acknowledgements. `consumer_id="0"` starts a new group at the beginning of the stream. |

Native factory options control Redis connections, stream retention, consumer groups and other transport settings. Use the same Redis destination type on the producer and its workers. [Taskiq Redis adapter](https://github.com/taskiq-python/taskiq-redis)
