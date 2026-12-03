# Papilio Tasks

Papilio Tasks submits typed background jobs by stable name. Producers can send work without importing the worker's handler. This checkout contains the first Taskiq capability in the 2.x rebuild.

## Try a job locally

Install the integration from this checkout:

```sh
python -m pip install '.[taskiq]'
```

Save the following as `example.py` and run `python example.py`. The in-memory broker executes a native Taskiq handler locally and prints the execution ID. A distributed producer can use the same job declaration with its configured broker.

```python
import asyncio

from papilio_tasks.taskiq import InMemoryBroker, Job

refresh = Job[[int], int]("prices.refresh", result=int)
broker = InMemoryBroker(await_inplace=True)


@broker.task(task_name=refresh.name)
async def refresh_prices(catalog_id: int) -> int:
    return catalog_id


async def main() -> None:
    await broker.startup()
    try:
        job_id = await refresh.enqueue(broker, 17)
        print(job_id)
    finally:
        await broker.shutdown()


asyncio.run(main())
```

`enqueue` returns the execution ID after the native send completes. For a caller-assigned ID, routing labels or a native typed result handle, prepare a sender with `refresh.sender(broker, execution_id="run-17", labels={"queue_name": "prices"})`, then submit with `await sender.kiq(17)`. Each sender has its own options. The caller manages the broker's lifecycle and chooses the transport and result backend.

The [capability inventory](CAPABILITIES.md) describes the full target. The previous release is available at Git tag `v1.11.0`.
