# Run a Dramatiq actor in a separate worker

Put each actor in the feature that owns its behavior. Compose the feature routers in the worker module and choose the broker there. The feature module can also be imported by applications that need to send its messages.

## Install a broker and the CLI

Dramatiq support is currently available from a [locally built wheel](../../DEVELOPMENT.md#local-checks). In a virtual environment, install that wheel with the extras for your backend and the CLI. Replace the filename with the wheel produced by the build.

```bash
python -m pip install './dist/papilio_tasks-4.0.0-py3-none-any.whl[dramatiq-redis,dramatiq-cli]'
```

| Extra | Use |
| --- | --- |
| `dramatiq` | Actors and the in-process `StubBroker` for tests |
| `dramatiq-redis` | Redis broker, with a URL or an existing synchronous Redis client |
| `dramatiq-rabbitmq` | RabbitMQ broker, with native connection, queue, priority, and publisher confirmation options |
| `dramatiq-cli` | Worker command with Rich terminal output |
| `dramatiq-dishka` | [Worker services and an application-scoped producer](dishka.md) |
| `dramatiq-memcached` | Memcached results and shared rate limits |
| `dramatiq-prometheus` | Prometheus metrics for CLI workers |
| `dramatiq-all` | Both broker drivers and Rich terminal output |

Start a local Redis instance or use an existing server. Set `REDIS_URL` in the worker and sender environments.

```bash
export REDIS_URL=redis://127.0.0.1:6379/0
```

## Keep actor declarations in the feature

Save this as `billing.py`.

```python
from papilio_tasks.dramatiq import ActorRouter

router = ActorRouter(queue_name="billing")


@router.actor(max_retries=2)
async def invoice(order_id: str) -> None:
    print(f"Invoice created for {order_id}", flush=True)
```

Actors inherit the router's default queue. Pass `queue_name` to `@router.actor()` for an individual actor's queue. In an existing deployment, set `actor_name` explicitly when you need to keep the actor's wire name across a function rename.

## Start the worker

Save this as `worker.py`.

```python
from os import environ

from papilio_tasks.dramatiq.brokers.redis import RedisBroker
from papilio_tasks.dramatiq.middlewares import AsyncIO

from billing import router

broker = RedisBroker(url=environ["REDIS_URL"], namespace="demo-dramatiq")
broker.add_middleware(AsyncIO())
broker.include_router(router)
```

Add each feature's router with `broker.include_router()` during setup. Workers can consume all declared queues or run a subset with `--queues`. An `async def` actor uses Dramatiq's `AsyncIO` middleware.

```bash
papilio-dramatiq worker run worker:broker --processes 1 --threads 2 --queues billing
```

## Send from another process

Save this as `send.py` and run `python send.py` in a second terminal.

```python
from os import environ

from papilio_tasks.dramatiq.brokers.redis import RedisBroker

from billing import invoice

broker = RedisBroker(url=environ["REDIS_URL"], namespace="demo-dramatiq")
try:
    message = invoice.message("ORD-42")
    broker.enqueue(message)
finally:
    broker.close()
```

The worker prints `Invoice created for ORD-42`. The sender only needs the actor declaration and the same broker settings. `enqueue()` is a synchronous network operation.

To use RabbitMQ, install `dramatiq-rabbitmq` in place of `dramatiq-redis` and use `RabbitmqBroker(url=environ["RABBITMQ_URL"], confirm_delivery=True)` from `papilio_tasks.dramatiq.brokers.rabbitmq` for both processes. For tests, `papilio_tasks.dramatiq.brokers.stub.StubBroker` runs in process.

For application-wide async publishing or a sequence of actors, see [Run a pipeline across feature modules](pipelines.md).

For native results, delivery policies, rate limits, and recurring jobs, see [Operate Dramatiq workers](operations.md).
