# Taskiq middleware

Attach middleware instances to each worker broker through Taskiq's `with_middlewares()`. Create fresh instances for each broker.

Import the common middleware from `papilio_tasks.taskiq.middlewares`. The worker selects one retry mode for each broker.

## See a task retry locally

Install `papilio-tasks[taskiq]` as in the [quickstart](quickstart.md). This example fails its first attempt with `TimeoutError`, retries on the same task ID, and returns a value on the second attempt. The feature declares which errors it can retry. The application adds the middleware when it builds the broker.

Save this as `retry_demo.py`.

```python
import asyncio
import logging

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.memory import (
    InMemoryApp,
    InMemoryBroker,
    InMemoryRouter,
)
from papilio_tasks.taskiq.middlewares import (
    SimpleRetryMiddleware,
    TaskLoggingMiddleware,
)

router = InMemoryRouter()
attempts = 0


@router.task(retry=Retry(1, on=(TimeoutError,)))
async def refresh_rate() -> int:
    global attempts
    attempts += 1
    if attempts == 1:
        raise TimeoutError("rate service took too long")
    return 125


def create_broker() -> InMemoryBroker:
    return InMemoryBroker().with_middlewares(
        SimpleRetryMiddleware(), TaskLoggingMiddleware()
    )


app = InMemoryApp(broker_factory=create_broker)
app.include_router(router)


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    async with app.run() as runner:
        job = await runner.task(refresh_rate).kiq()
        result = await job.wait_result(timeout=5)
        print(f"Rate {result.raise_for_error().return_value} after {attempts} attempts")


if __name__ == "__main__":
    asyncio.run(main())
```

Run `python retry_demo.py`. The logs show the failed attempt and the successful retry. The script prints `Rate 125 after 2 attempts`. Use a [delayed retry](#delay-the-next-attempt) when you need to give the underlying service time to recover.

## Log task attempts

```python
from application import rabbit

from papilio_tasks.taskiq.middlewares import TaskLoggingMiddleware

broker = rabbit.create_broker().with_middlewares(TaskLoggingMiddleware())
```

Configure `papilio_tasks.taskiq.tasks` in your application's logging setup or pass your own logger to the middleware. Each completed attempt emits a record with task ID, registered name, retry count, execution duration, outcome and exception type. Failures use warning level. A result suppressed by Taskiq is recorded as `result_skipped`. Records omit arguments and return values.

## Retry selected task errors

Install the extra for your broker. For RabbitMQ, use `python -m pip install 'papilio-tasks[taskiq-rabbit]'`. Declare a retry policy on the feature router's task.

```python
from billing.service import issue_invoice

from papilio_tasks.taskiq import Retry
from papilio_tasks.taskiq.brokers.rabbit import RabbitRouter

billing = RabbitRouter(queue="billing")
transient_errors = Retry(max_retries=2, on=(TimeoutError,))


@billing.task(retry=transient_errors)
async def invoice(invoice_id: str) -> str:
    return await issue_invoice(invoice_id)
```

In the worker entrypoint, attach the middleware to the broker that your application assembled with `include_router(billing)`.

```python
from application import rabbit

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware

broker = rabbit.create_broker().with_middlewares(SimpleRetryMiddleware())
```

Run `papilio-tasks broker run worker:broker`. This policy allows one initial execution and up to two retries on `TimeoutError`. `Retry(2)` matches `Exception` subclasses. Use `retry=False` to opt out when the worker enables retry by default. Each attempt keeps the task ID, arguments and destination. After a successful retry send, the next attempt supplies the result. If the broker cannot confirm publication, the reader gets the original task error. A retry already accepted by the broker can later replace that result.

`RetryMiddleware`, `RetryPolicy` and `retry_with` remain available from `middlewares.retry` for existing declarations. Workers can also use native Taskiq labels. When `retry=` sets the policy, supply the limit and exception filter through that option. Worker-level `default_retry_count` follows Taskiq and includes the initial attempt. [Taskiq retry options](https://taskiq-python.github.io/available-components/middlewares.html)

## Delay the next attempt

Use `SmartRetryMiddleware` with a transport that supports delayed sends in its current topology. Set `default_delay` in seconds. Taskiq 0.13 uses `base × retry number` up to `max_delay_exponent` when `use_delay_exponent=True`. `use_jitter=True` adds jitter using Taskiq's native delay calculation. The middleware keeps the base delay stable across republishes.

```python
from papilio_tasks.taskiq.middlewares import SmartRetryMiddleware

retry = SmartRetryMiddleware(
    default_delay=5,
    use_delay_exponent=True,
    max_delay_exponent=60,
    use_jitter=True,
)
```

A worker can also use `SmartRetryMiddleware(default_delay=5, schedule_source=writer)`. Start and close the writer with the worker's lifecycle. Each retry attempt uses a schedule ID derived from its task ID and attempt number. Run beat with a separate instance of the same source pointed at the same store and prefix. The original task error is saved if the worker cannot confirm the write. A successful write leaves the result pending until execution resumes. With a Papilio-managed source, a one-time record stays eligible on the next beat refresh after a send failure. Beat retries cleanup separately when the broker has already confirmed publication. A lost broker confirmation can result in repeated delivery. Keep one active beat per schedule namespace if delivery must be coordinated. [Scheduler guide](schedulers.md#change-a-persisted-schedule)

Immediate retry, RabbitMQ delayed queues and Redis-backed beat delivery were verified. Direct retry requires a broker configuration that awaits publication. The Papilio SQS adapters send retries directly and use a stable deduplication ID for each FIFO attempt. Use a schedule source for FIFO retry delays. [SQS retry guide](sqs.md#schedule-and-retry-sqs-tasks) · [Taskiq middleware contract](https://taskiq-python.github.io/extending-taskiq/middleware.html)

## Track retry handoffs

Configure `papilio_tasks.taskiq.retries` at INFO to collect retry handoffs. Warnings cover unconfirmed handoffs and errors raised by a send hook after publication was confirmed. Each record includes `task_name`, `task_id`, `task_retry_count`, `retry_phase`, `retry_outcome` and `retry_error_type`. The record omits arguments, return values and exception messages.

| Phase | Confirmation |
| --- | --- |
| `publish` | The worker's broker accepted the direct retry. |
| `store` | The schedule source accepted the pending retry. |
| `dispatch` | Beat confirmed broker publication of a retry from a Papilio-managed schedule source. |

`retry_outcome` is `confirmed` or `unconfirmed`. An unconfirmed operation may have failed before publication or lost its acknowledgement after acceptance. A confirmed operation can carry a hook error type while the published retry still owns the next result. Beat cleanup has separate diagnostics.

For counters derived from logs, group by `task_name`, `retry_phase` and `retry_outcome`. Use the logical ID and attempt number to correlate the records of one task. Attach Taskiq's native `OpenTelemetryMiddleware` on each broker that needs general send and execution spans. [Taskiq OpenTelemetry middleware](https://taskiq-python.github.io/available-components/middlewares.html#opentelemetry-middleware)
