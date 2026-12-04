# Taskiq brokers

The in-memory and RabbitMQ packages expose Taskiq's native classes and constructor options. Importing a specific backend selects its optional dependency. Construct a fresh broker for each application or process and let that process own startup and shutdown. [Taskiq broker documentation](https://taskiq-python.github.io/available-components/brokers.html)

Use [modular RabbitMQ routing](#compose-a-modular-rabbitmq-worker) to register feature routers and dispatch their tasks across queues.

## Run a task in memory

Install from the repository checkout.

```bash
python -m pip install '.[taskiq]'
```

Save as `local_tasks.py`.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryBroker

broker = InMemoryBroker()


@broker.task
async def add_one(value: int) -> int:
    return value + 1


async def main() -> None:
    async with broker:
        job = await add_one.kiq(41)
        result = await job.wait_result(timeout=5)
        print(result.return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

`python local_tasks.py` prints `42`. Tasks and results stay in the local process.

## Compose local task modules

Install the `taskiq` extra as above. Use `InMemoryApp` to register each feature's task functions on one native broker for the execution scope. Save as `local_app.py`.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryApp


async def invoice(invoice_id: str) -> str:
    return invoice_id.upper()


def report(rows: int) -> int:
    return rows + 1


billing_tasks = (invoice,)
reporting_tasks = (report,)

app = InMemoryApp()
app.include_tasks(*billing_tasks)
app.include_tasks(*reporting_tasks)


async def main() -> None:
    async with app.run() as runner:
        invoice_task = runner.task(invoice)
        report_task = runner.task(report)
        invoice_job = await invoice_task.kiq(invoice_id="inv-42")
        report_job = await report_task.kiq(rows=2)
        invoice_result = await invoice_job.wait_result(timeout=5)
        report_result = await report_job.wait_result(timeout=5)
        print(invoice_result.return_value, report_result.return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

`python local_app.py` prints `INV-42 3`. `include_tasks()` accepts Python functions and rejects duplicate task names as a group. `runner.task()` resolves the original function to its native Taskiq handle and raises `ValueError` if the function is unavailable in that run.

Each `app.run()` owns a fresh broker. Use its task handles inside that context. At exit, the app waits for running jobs and any work they enqueue, then shuts down the broker. Pass a `broker_factory` that returns a fresh `InMemoryBroker` to customize native settings such as result retention or `await_inplace`. [Taskiq InMemory broker documentation](https://taskiq-python.github.io/available-components/brokers.html#inmemorybroker)

## Schedule and retry local tasks

Use an `InMemoryRouter` when a feature needs named tasks, cron or interval schedules, retry policies or native labels. Save this example as `local_beat.py`.

```python
from papilio_tasks.taskiq import Interval, Retry
from papilio_tasks.taskiq.brokers.memory import (
    InMemoryApp,
    InMemoryBroker,
    InMemoryRouter,
)
from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

billing = InMemoryRouter()


@billing.task(
    name="billing.refresh",
    schedule=Interval(30),
    retry=Retry(2, on=(TimeoutError,)),
)
async def refresh() -> None:
    print("Refreshed billing cache", flush=True)


def broker_factory() -> InMemoryBroker:
    broker = InMemoryBroker()
    return broker.with_middlewares(SimpleRetryMiddleware())


app = InMemoryApp(broker_factory=broker_factory)
app.include_router(billing)
scheduler = app.create_scheduler()
```

Run `papilio-tasks scheduler beat local_beat:scheduler`. The beat process executes `refresh` on its first tick and every 30 seconds. It drains running jobs and immediate retries on shutdown. The same application supports manual execution with `await runner.task(refresh).kiq()` inside `app.run()`. Each runtime has its own broker and in-memory results. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors)

## Deliver a task through RabbitMQ

Install from the repository checkout and start a RabbitMQ service. Set `PAPILIO_RABBITMQ_URL` to its AMQP URL in both the worker and producer environments.

```bash
python -m pip install '.[taskiq-rabbit]'
```

Save as `rabbit_tasks.py`.

```python
import asyncio
from os import environ

from papilio_tasks.taskiq.brokers.rabbit import AioPikaBroker, Queue

queue = Queue(name="papilio-demo")
broker = AioPikaBroker(environ["PAPILIO_RABBITMQ_URL"], task_queues=[queue])


@broker.task(task_name="papilio_demo.add_one")
async def add_one(value: int) -> None:
    print(value + 1, flush=True)


async def main() -> None:
    try:
        await broker.startup()
        await add_one.kiq(41)
    finally:
        await broker.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
```

Start the native Taskiq worker in one terminal.

```bash
taskiq worker rabbit_tasks:broker --workers 1
```

Run the producer from the same directory in another terminal.

```bash
python rabbit_tasks.py
```

The worker prints `42`. The producer exits after publishing the task. The RabbitMQ package also exposes `Exchange` and `QueueType`, so applications can build their exchange and queue topology in the broker configuration. Applications that need to wait for a RabbitMQ task's result can configure a Taskiq result backend shared with the worker. [RabbitMQ adapter documentation](https://github.com/taskiq-python/taskiq-aio-pika)

## Compose a modular RabbitMQ worker

With `papilio-tasks[taskiq-rabbit]` installed, declare task destinations in each feature module.

```python
# billing_tasks.py
from papilio_tasks.taskiq.brokers.rabbit import RabbitRouter

billing = RabbitRouter(queue="papilio-billing")


@billing.task
async def issue_invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)


@billing.task(queue="papilio-priority")
async def retry_payment(invoice_id: str) -> None:
    print(f"Retried {invoice_id}", flush=True)
```

Include the router once. Each worker uses the same application configuration and can choose which queues it handles.

```python
# task_app.py
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.rabbit import RabbitApp

rabbit = RabbitApp(
    url=environ["PAPILIO_RABBITMQ_URL"],
    exchange="papilio-jobs",
    queue="papilio-default",
)
rabbit.include_router(billing)
```

```python
# jobs_worker.py
from task_app import rabbit

broker = rabbit.create_broker()
```

```python
# send_jobs.py
import asyncio

from billing_tasks import issue_invoice, retry_payment
from task_app import rabbit


async def main() -> None:
    async with rabbit.producer() as producer:
        await producer.send(issue_invoice, invoice_id="INV-42")
        await producer.send(retry_payment, invoice_id="INV-42")


if __name__ == "__main__":
    asyncio.run(main())
```

Run `taskiq worker jobs_worker:broker --workers 1` and `python send_jobs.py` in separate terminals. The worker prints `Issued INV-42` and `Retried INV-42` after receiving them from the billing and priority queues. `rabbit.create_broker(queues=("papilio-priority",))` creates a worker for the priority queue alone.

The queue follows task, router and application defaults in that order. A router may choose an exchange. All resolved queues on the same exchange share a broker in the producer. In a long-running application, enter `rabbit.producer()` in the sending process's lifespan and pass the same producer to handlers. That scope opens the connections once, `send` reuses them, and leaving the scope closes them. Include routers before constructing workers or entering a producer context.

With an existing Dishka container, use the [RabbitMQ producer provider](rabbit-dishka.md) to manage that lifespan.

### Native configuration

String exchange names create direct exchanges. Pass native `Exchange` and `Queue` objects to specify options such as durability or a concrete routing key. `RabbitApp` resolves one destination per task, so its automatic routing supports direct exchanges and topic exchanges with concrete binding keys. A custom `broker_factory(url, exchange, queues)` can configure native options such as QoS or a result backend. Have it create a fresh `AioPikaBroker` for the supplied topology with the native `queue_name` routing label. Use `AioPikaBroker` directly for applications that manage routing patterns or topology themselves. [RabbitMQ adapter documentation](https://github.com/taskiq-python/taskiq-aio-pika)

## Keep task messages compatible

Set `name=` on a router task when its registered name must survive a module or function rename. For an existing task, keep the exact registered name already used in queued messages and saved schedules. Keep its input arguments compatible until those messages and schedules have been processed or migrated.

Create a fresh native broker in the app's `broker_factory`. Apply shared wire settings there with Taskiq's `with_serializer()`, `with_formatter()` or `with_id_generator()`. Use compatible serializers and formatters on senders, workers and beat. Configure process-specific middleware and event handlers on the broker that owns those hooks. The [Redis guide](redis.md#configure-routing-and-delivery) and [RabbitMQ example](#native-configuration) describe each factory's transport options. [Taskiq message format](https://taskiq-python.github.io/guide/message-format.html)
