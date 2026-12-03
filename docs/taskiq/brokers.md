# Taskiq brokers

The in-memory and RabbitMQ packages expose Taskiq's native classes and constructor options. Importing a specific backend selects its optional dependency. Construct a fresh broker for each application or process and let that process own startup and shutdown. [Taskiq broker documentation](https://taskiq-python.github.io/available-components/brokers.html)

See the [modular routing proposal](../design.md#a-route-per-feature) for the planned per-router queue and exchange configuration.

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
