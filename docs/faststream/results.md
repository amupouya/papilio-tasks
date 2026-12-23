# FastStream results and progress

Use `send` for a message with one logical subscriber. The publisher receives an ID after the transport accepts the publication. The subscriber returns a JSON-compatible value and can report progress. Use `publish` for ordinary events and fan-out.

## Run the development example

This extra is unreleased. Build the wheel in the checkout and install it in a fresh environment. The example uses Redis for both the list transport and result storage. Other transports can use the same storage backend.

```bash
bash scripts/build-distributions.sh
python -m venv /tmp/papilio-results
wheel=(dist/*.whl)
/tmp/papilio-results/bin/python -m pip install "${wheel[0]}[faststream-redis,faststream-results-redis]"
```

With a local Redis server running, save this example as `results_demo.py`.

```python
import asyncio
import os
from datetime import timedelta
from uuid import uuid4

from papilio_redis import Client
from papilio_tasks.faststream.brokers.redis_list import (
    RedisListApp,
    RedisListEvent,
    RedisListRouter,
)
from papilio_tasks.faststream.results import (
    ProgressTracker,
    ResultMiddleware,
    ResultReader,
)
from papilio_tasks.faststream.results.redis import RedisResultBackend

url = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
queue = uuid4().hex
event = RedisListEvent(int, name="double", list=queue)
router = RedisListRouter()


@router.subscriber(event)
async def double(number: int, progress: ProgressTracker) -> int:
    await progress.set_progress("processing", meta={"input": number})
    return number * 2


async def main() -> None:
    async with Client.from_url(url) as client:
        ttl = timedelta(hours=1)
        backend = RedisResultBackend(client, namespace="demo", ttl=ttl)
        reader = ResultReader(backend)
        app = RedisListApp(url)
        app.include_router(router)
        middleware = ResultMiddleware(backend)
        app.add_middleware(middleware)
        async with app, app.producer() as producer:
            message = await producer.send(event, 21)
            result = await reader.wait_result(message.id, timeout=5)
            progress = await reader.get_progress(message.id)
            print(result.value, progress.state if progress else None)


asyncio.run(main())
```

Run `/tmp/papilio-results/bin/python -I results_demo.py`. Expect `42 processing`. The state is the last progress report. The presence of a result indicates completion.

## Read from another process

Give the reader and worker the same Redis location and namespace. The reader needs no running broker connection. Supply your existing application-scoped `Client[bytes]` to the backend. Its owner closes the client. Choose a TTL long enough for readers to retrieve outcomes. Each progress update refreshes its own expiry. The first terminal result is retained until its separate TTL expires.

- `get_result(id)` returns `None` for a missing or expired key. A successful handler returning `None` produces a result with both `value` and `error` set to `None`.
- `get_results(ids)` uses one Redis MGET for a nonempty sequence, preserving order, duplicates and missing positions.
- `wait_result(id, timeout=5)` polls in seconds and raises `TimeoutError` on timeout. Cancelling a wait leaves the worker running.
- `get_progress(id)` returns the latest reported state and metadata, or `None`. Omit the tracker parameter for handlers that only return a value.

## Delivery semantics

The middleware uses the reserved `papilio-result-id` header. Install it on the worker before startup. Use one handler invocation per message and one logical consumer per tracked send. Concurrent replicas in the same consumer group are fine. Native batch handlers and multiple independent subscribers sharing one ID cannot provide a unique outcome. MQTT needs version 5 to carry headers.

A result records handler duration in seconds and either the JSON value or the exception class name. FastStream keeps its normal acknowledgement policy. Negative acknowledgements record retry progress. A configured JetStream delivery limit and Papilio RabbitMQ retry queue can identify the last failed attempt. When only the broker knows that retries stopped, a terminal result may never arrive. Use a bounded wait. Worker cancellation produces no terminal record.

A Redis write and handler side effects are separate operations. Make handlers safe to run again after a crash or a storage failure. Result retention does not deduplicate business operations.
