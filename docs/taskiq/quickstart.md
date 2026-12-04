# Run modular Taskiq jobs

Run a task in memory first, then build a small application with a Redis worker. You will keep each feature's tasks in its own module, compose them with `include_router()`, and add a recurring job to the same worker.

## Run a task in memory

Activate a [Python virtual environment](../installation.md#create-a-virtual-environment) and install the Taskiq extra.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

Save this as `jobs.py`. Declare the task on a feature router, then attach the router to `InMemoryApp`. The app executes the task in the current process and keeps the result there.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryRouter

billing = InMemoryRouter()


@billing.task
async def total_cents(unit_cents: int, quantity: int) -> int:
    return unit_cents * quantity


app = InMemoryApp()
app.include_router(billing)


async def main() -> None:
    async with app.run() as runner:
        task = runner.task(total_cents)
        job = await task.kiq(unit_cents=125, quantity=3)
        result = await job.wait_result(timeout=5)
        print(result.raise_for_error().return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

```console
$ python jobs.py
375
```

For a local application with several feature modules, use [`InMemoryApp`](brokers.md#compose-local-task-modules). Continue with Redis when your sending process and your worker need to run separately.

## Send a task to a separate worker

Install the Redis extra. Use a running Redis instance or, if you have Docker, start a disposable one on your machine.

```bash
python -m pip install '.[taskiq-redis]'
docker run --rm -d --name papilio-redis -p 127.0.0.1:6379:6379 redis:8.10.3-trixie
```

Run the installation command from a Papilio Tasks checkout. The example uses `redis://127.0.0.1:6379/0`. Set `PAPILIO_REDIS_URL` in each terminal if you use a different instance.

### Define tasks in the feature

Create a `billing` directory with an empty `__init__.py`. Save the following code as `billing/tasks.py`. The router holds the feature's declarations and the application registers them when it calls `include_router()`.

```python
from papilio_tasks.taskiq.brokers.redis_list import RedisListRouter

router = RedisListRouter()


@router.task(name="billing.total_cents")
async def total_cents(unit_cents: int, quantity: int) -> int:
    return unit_cents * quantity
```

### Compose the application

Save this as `redis_jobs.py` beside the `billing` directory. The application adds the feature's router and exports the broker that the worker will load. A broker factory enables the Redis result backend for both sending and execution. For jobs whose results you never read, [`RedisListApp`](redis.md) is sufficient.

```python
from os import environ

from billing.tasks import router as billing_router
from papilio_tasks.taskiq.brokers.redis_list import ListQueueBroker, RedisListApp
from papilio_tasks.taskiq.results.redis import RedisAsyncResultBackend

redis_url = environ.get("PAPILIO_REDIS_URL", "redis://127.0.0.1:6379/0")


def create_redis_broker(*, queue_name: str) -> ListQueueBroker:
    broker = ListQueueBroker(redis_url, queue_name=queue_name)
    results = RedisAsyncResultBackend(redis_url, result_ex_time=300)
    return broker.with_result_backend(results)


app = RedisListApp(queue="papilio-demo", broker_factory=create_redis_broker)
app.include_router(billing_router)
broker = app.create_broker()
```

`billing/tasks.py` owns the task, and `redis_jobs.py` owns the transport setup and composition. The router uses the application's `papilio-demo` queue by default. Other routers can use the same queue and worker. If a feature needs an isolated destination, configure it on the router and select it when you build a worker. [Redis routing and delivery](redis.md#configure-routing-and-delivery)

### Run the worker and send a job

In one terminal, activate the environment and run the worker from the directory containing `redis_jobs.py`.

```bash
papilio-tasks broker run redis_jobs:broker --workers 1
```

Save this as `send_job.py` in the same directory. The sender opens the producer, publishes the task using the original Python function, and reads the result using the returned job handle.

```python
import asyncio

from billing.tasks import total_cents
from redis_jobs import app


async def main() -> None:
    async with app.producer() as producer:
        job = await producer.send(total_cents, unit_cents=125, quantity=3)
        result = await job.wait_result(timeout=5)
        print(result.raise_for_error().return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

Run the sender from another terminal with the same environment activated.

```console
$ python send_job.py
375
```

The worker logs `Executing task billing.total_cents`. The sender and worker share a Redis queue for delivery and use Redis to exchange the result. In a long-running API or service, keep one producer context open for the service's lifetime and reuse it across sends. [Read results by task ID](results.md)

## Run a recurring task with beat

Add a second feature beside `billing`. Create a `reporting` directory with an empty `__init__.py`, then save this as `reporting/tasks.py`.

```python
from papilio_tasks.taskiq import Interval
from papilio_tasks.taskiq.brokers.redis_list import RedisListRouter

router = RedisListRouter()


@router.task(name="reporting.heartbeat", schedule=Interval(5))
async def heartbeat() -> None:
    print("Reporting heartbeat received", flush=True)
```

In `redis_jobs.py`, add this import to the other imports.

```python
from reporting.tasks import router as reporting_router
```

Then use this application setup at the end of `redis_jobs.py`.

```python
app = RedisListApp(queue="papilio-demo", broker_factory=create_redis_broker)
app.include_router(billing_router)
app.include_router(reporting_router)
broker = app.create_broker()
scheduler = app.create_scheduler()
```

The application now loads both features through their routers. Stop the worker with Ctrl+C, then run the same worker command again so it registers both sets of tasks. In another terminal, run beat from the same directory.

```bash
papilio-tasks scheduler beat redis_jobs:scheduler
```

Beat sends `reporting.heartbeat` to Redis every five seconds. Look for messages like these in the two terminals.

| Terminal | Message |
| --- | --- |
| Beat | `Sending task reporting.heartbeat with schedule_id …` |
| Worker | `Executing task reporting.heartbeat with ID: …` |
| Worker | `Reporting heartbeat received` |

Beat reads the schedule and sends the message. The worker imports and runs the task from its registered router. The same worker keeps handling `billing.total_cents` from `send_job.py`, including while beat is stopped.

Press Ctrl+C in the beat and worker terminals when you finish. If you started the disposable Redis container above, stop it with `docker stop papilio-redis`.

## Next steps

- [Give each feature its own RabbitMQ queue](brokers.md#compose-a-modular-rabbitmq-worker) and choose which queues each worker handles.
- [Give a task a cron schedule or reschedule it by ID](schedulers.md).
- [Reuse application services in your tasks](dishka.md) with Dishka.
- [Diagnose a task that fails or never reaches the worker](troubleshooting.md).
