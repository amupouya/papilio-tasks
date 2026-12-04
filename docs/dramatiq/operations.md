# Operate Dramatiq workers

The feature router owns actor policies, and the worker setup chooses middleware and shared stores. Use the same broker URL and namespace for sending and consuming. Choose the result store independently when an application needs to read completed jobs.

## Read a job result

Follow the [installation and Redis setup](quickstart.md#install-a-broker-and-the-cli) and use the [connection factory](pipelines.md#register-actors-and-start-the-worker). Save `reports.py`.

```python
from papilio_tasks.dramatiq import ActorRouter

router = ActorRouter(queue_name="reports")


@router.actor(store_results=True, max_retries=0)
def total_cents(amounts: list[int]) -> int:
    if any(amount < 0 for amount in amounts):
        raise ValueError("Amounts must be non-negative")
    return sum(amounts)
```

Save `worker.py`. Add `Results` before registering actors that use its options.

```python
from papilio_tasks.dramatiq.results import Results
from papilio_tasks.dramatiq.results.redis import RedisBackend

from connection import create_broker
from reports import router

broker = create_broker()
results = RedisBackend(client=broker.client, namespace="demo-results")
broker.add_middleware(Results(backend=results))
broker.include_router(router)
```

```bash
papilio-dramatiq worker run worker:broker --processes 1 --threads 2 --queues reports
```

Save `send_report.py`. This sender uses a separate Redis client for reading results and closes it after the read.

```python
from asyncio import run
from os import environ

from redis import Redis

from papilio_tasks.dramatiq import Message, open_producer
from papilio_tasks.dramatiq.results.redis import RedisBackend

from connection import create_broker
from reports import total_cents


async def submit() -> Message[int]:
    async with open_producer(create_broker) as producer:
        message = total_cents.message([125, 250])
        return await producer.enqueue(message, delay=1_000)


if __name__ == "__main__":
    receipt = run(submit())
    with Redis.from_url(environ["REDIS_URL"]) as client:
        results = RedisBackend(client=client, namespace="demo-results")
        print(receipt.get_result(backend=results, block=True, timeout=5_000))
```

Run `python send_report.py`. It prints `375` after the delayed job executes. The native `Message[int]` retains the actor's return type. Pass the same result store and namespace to publisher-side readers. `get_result()` performs synchronous I/O.

| Result behavior | What to handle |
| --- | --- |
| Pending or expired result | `ResultMissing` for an immediate read |
| Wait expires | `ResultTimeout` for a blocking read |
| Actor exhausts retries or fails permanently | `ResultFailure`, with `orig_exc_type` and `orig_exc_msg` from the worker exception |
| Lifetime | `Results(result_ttl=...)` or `@router.actor(result_ttl=...)`, in milliseconds |

Redis waits use whole seconds. The built-in in-process `StubBackend` is for testing. Select `papilio_tasks.dramatiq.results.memcached.MemcachedBackend` and install `dramatiq-memcached` to use Memcached. A RabbitMQ worker can use either remote result store. [Dramatiq result behavior](https://dramatiq.io/cookbook.html#results)

## Set delivery policies on the actor

- Use `max_retries`, `min_backoff`, and `max_backoff` with the built-in `Retries` middleware. Use `throws` for exceptions that should fail immediately or `retry_when` for an actor-specific predicate. Raise `Retry(delay=...)` to request a specific delay. Dramatiq measures these delays in milliseconds.
- Use `on_success` and `on_failure` for callbacks, and `on_retry_exhausted` for a terminal retry callback. Set the option to the registered callback actor's `actor_name`. An `on_failure` callback can run on every failed attempt.
- Use `max_age`, `time_limit`, and `notify_shutdown` with the native worker middleware. `CurrentMessage` exposes delivery metadata inside an actor once it is installed. `GroupCallbacks` supports a callback after all members of a group succeed. Configure it on workers and on the broker that submits the group, with the same shared rate-limiter store. [Dramatiq middleware](https://dramatiq.io/reference.html#middleware) · [Callbacks](https://dramatiq.io/cookbook.html#callbacks)

## Share a limit across workers

Build the limiter with a stable key that represents the resource being limited. Use Redis for `ConcurrentRateLimiter`. For example, guard a sync actor that sends reports to a service with one shared slot.

```python
from os import environ

from papilio_tasks.dramatiq import ActorRouter, Retry
from papilio_tasks.dramatiq.rate_limits import ConcurrentRateLimiter
from papilio_tasks.dramatiq.rate_limits.redis import RedisBackend

rate_backend = RedisBackend(url=environ["REDIS_URL"])
limiter = ConcurrentRateLimiter(rate_backend, "reports:upload", limit=1, ttl=30_000)
router = ActorRouter(queue_name="reports")


@router.actor()
def upload(report_id: str) -> None:
    with limiter.acquire(raise_on_failure=False) as acquired:
        if not acquired:
            raise Retry(delay=500)
        print(f"Uploading {report_id}", flush=True)
```

Pick a TTL longer than the work that holds the slot. For a rate over time, `BucketRateLimiter` uses fixed buckets in milliseconds and `WindowRateLimiter` uses a sliding window in seconds. Both accept Redis or Memcached. These are synchronous backend operations. The native Memcached increment can change the concurrency counter even when it rejects an acquisition, so that key can remain over the limit after a holder releases its slot. Use the rate-limiter `StubBackend` in in-process tests. [Dramatiq rate limiters](https://dramatiq.io/reference.html#rate-limiting) · [Memcached implementation](https://github.com/Bogdanp/dramatiq/blob/v2.2.1/dramatiq/rate_limits/backends/memcached.py#L51-L55)

## Run periodic submissions

Use the native enqueue `delay` for one scheduled delivery. Use APScheduler for recurring dispatch. Install `APScheduler>=3.11,<4` in the scheduling application. The same application owns the producer and scheduler. Save `schedule_reports.py`.

```python
from asyncio import Event, run

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from papilio_tasks.dramatiq import open_producer

from connection import create_broker
from reports import total_cents


async def schedule_reports() -> None:
    async with open_producer(create_broker) as producer:

        async def submit_report() -> None:
            await producer.send(total_cents, [125, 250])

        scheduler = AsyncIOScheduler(timezone="UTC")
        scheduler.add_job(
            submit_report, "interval", minutes=5, id="totals", max_instances=1
        )
        scheduler.start()
        try:
            await Event().wait()
        finally:
            scheduler.shutdown(wait=False)


if __name__ == "__main__":
    try:
        run(schedule_reports())
    except KeyboardInterrupt:
        pass
```

```bash
python schedule_reports.py
```

Run the scheduler as a separate process alongside the reports worker. APScheduler owns the job ID and schedule changes through `pause_job`, `resume_job`, `reschedule_job`, and `remove_job`. The worker runs the messages already submitted to the broker. For stopping an actor that is already running, the upstream cookbook describes the separate `dramatiq-abort` middleware. [Dramatiq scheduling recipe](https://dramatiq.io/cookbook.html#scheduling) · [APScheduler job management](https://apscheduler.readthedocs.io/en/3.x/userguide.html#modifying-jobs) · [Dramatiq aborting recipe](https://dramatiq.io/cookbook.html#aborting)

## Enable metrics and watch mode

Install `dramatiq-prometheus` with the worker's broker extra. Set `dramatiq_prom_host`, `dramatiq_prom_port`, and a fresh `dramatiq_prom_db` directory before launching the CLI. Add the middleware to the same worker broker.

```python
from papilio_tasks.dramatiq.middlewares.prometheus import Prometheus

broker.add_middleware(Prometheus())
```

The CLI starts Dramatiq's metrics process. Scrape `/metrics` on the configured address. Execution, error, retry, and duration metrics carry actor and queue labels. For local reload, install `dramatiq[watch]` and pass `--watch .` to `papilio-dramatiq worker run`. Both features use the native worker runner. [Dramatiq operations](https://dramatiq.io/advanced.html#operations)
