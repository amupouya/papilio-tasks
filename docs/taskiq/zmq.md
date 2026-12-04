# ZeroMQ broker

Install the extra. The example runs the publisher and worker on the same host over TCP.

```bash
python -m pip install 'papilio-tasks[taskiq-zmq]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.zmq import ZeroMQRouter

billing = ZeroMQRouter()


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)
```

Create the shared configuration in `zmq_app.py`.

```python
from functools import partial

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.zmq import ZeroMQApp, ZeroMQBroker

endpoint = "tcp://127.0.0.1:5555"
factory = partial(ZeroMQBroker, zmq_pub_host=endpoint, zmq_sub_host=endpoint)
zmq = ZeroMQApp(broker_factory=factory)
zmq.include_router(billing)
```

Expose the subscriber in `zmq_worker.py`.

```python
from zmq_app import zmq

broker = zmq.create_broker()
```

Send a task from `send_zmq.py`.

```python
from asyncio import run

from billing_tasks import invoice
from zmq_app import zmq


async def main() -> None:
    async with zmq.producer() as producer:
        await producer.wait_for_worker(timeout=30)
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Run `python send_zmq.py`, then start `papilio-tasks broker run zmq_worker:broker --workers 1` in another terminal while the publisher waits. The worker prints `Issued INV-42`.

## Connection ownership and delivery

Routers share the publisher endpoint and group tasks by feature. `zmq_pub_host` is the bind address and `zmq_sub_host` is the address the worker connects to. A long-running sender enters `zmq.producer()` once during its lifespan. `wait_for_worker()` waits for the subscription to reach the publisher and raises `TimeoutError` if the deadline expires. [ZeroMQ publisher sockets](https://libzmq.readthedocs.io/en/latest/zmq_socket.html)

Taskiq uses best-effort PUB/SUB delivery. The publisher broadcasts to connected subscribers, so run one worker process per publisher. The readiness check covers the initial subscription. Delivery and execution have no acknowledgement from this transport. [Taskiq ZeroMQ broker](https://taskiq-python.github.io/available-components/brokers.html#zeromqbroker)

## Schedule and retry ZeroMQ tasks

Add this task to `billing_tasks.py` on the same `billing` router.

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

Add `scheduler = zmq.create_scheduler()` to `zmq_worker.py`. Run `papilio-tasks broker run zmq_worker:broker --workers 1` and `papilio-tasks scheduler beat zmq_worker:scheduler` in separate processes. Beat owns the publisher endpoint and waits for a worker subscription before dispatching. Use `subscription_timeout=` to change the five-second startup wait. Reserve the endpoint for one publisher process. [ZeroMQ bind behavior](https://libzmq.readthedocs.io/en/latest/zmq_bind.html)

To enable the declared retry policy, install `taskiq-redis` alongside `taskiq-zmq` and set `PAPILIO_REDIS_URL` to a running Redis instance. Replace the worker and scheduler setup with this configuration.

```python
# zmq_worker.py
from os import environ

from taskiq import TaskiqEvents, TaskiqState
from zmq_app import zmq

from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware
from papilio_tasks.taskiq.schedulers.sources.redis import ListRedisScheduleSource

url = environ["PAPILIO_REDIS_URL"]
writer = ListRedisScheduleSource(url, prefix="zmq-schedules")
reader = ListRedisScheduleSource(url, prefix="zmq-schedules")
retry = SmartRetryMiddleware(default_delay=5, schedule_source=writer)
broker = zmq.create_broker().with_middlewares(retry)
scheduler = zmq.create_scheduler(sources=[reader])


@broker.on_event(TaskiqEvents.WORKER_STARTUP)
async def start_writer(_state: TaskiqState) -> None:
    await writer.startup()


@broker.on_event(TaskiqEvents.WORKER_SHUTDOWN)
async def stop_writer(_state: TaskiqState) -> None:
    await writer.shutdown()
```

The worker stores each retry in Redis for beat to send over the publisher socket. The worker's ZeroMQ subscription receives the retry as a new delivery with the original task ID. Run beat with `--update-interval 5` to refresh the schedule source every five seconds. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors)
