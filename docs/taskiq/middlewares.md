# Taskiq middleware

Attach middleware instances to each worker broker through Taskiq's `with_middlewares()`. Create fresh instances for each broker.

The `logging` module exports `TaskLoggingMiddleware`. The `retry` package exports `RetryMiddleware`, `RetryPolicy` and `retry_with`. You can also import `RetryMiddleware` from `retry.middleware`.

## Log task attempts

```python
from application import rabbit

from papilio_tasks.taskiq.middlewares.logging import TaskLoggingMiddleware

broker = rabbit.worker().with_middlewares(TaskLoggingMiddleware())
```

Configure `papilio_tasks.taskiq.tasks` in your application's logging setup or pass your own logger to the middleware. Each completed attempt emits a record with task ID, registered name, retry count, execution duration, outcome and exception type. Failures use warning level. A result suppressed by Taskiq is recorded as `result_skipped`. Records omit arguments and return values.

## Retry selected task errors

Install the extra for your broker. For RabbitMQ, use `python -m pip install '.[taskiq-rabbit]'`. Declare retry policy alongside the feature task.

```python
from billing.service import issue_invoice

from papilio_tasks.taskiq.brokers.rabbit import RabbitRouter
from papilio_tasks.taskiq.middlewares.retry import RetryPolicy, retry_with

billing = RabbitRouter(queue="billing")
transient_errors = RetryPolicy(max_retries=2, exceptions=(TimeoutError,))


@billing.task
@retry_with(transient_errors)
async def invoice(invoice_id: str) -> str:
    return await issue_invoice(invoice_id)
```

In the worker entrypoint, attach the middleware to the broker that your application assembled with `include_router(billing)`.

```python
from application import rabbit

from papilio_tasks.taskiq.middlewares.retry import RetryMiddleware

broker = rabbit.worker().with_middlewares(RetryMiddleware())
```

Run `papilio-tasks broker run worker:broker`. This policy allows one initial execution and up to two retries on `TimeoutError`. Each attempt keeps the task ID, arguments and destination. After a successful retry send, the next attempt supplies the result. If the broker cannot confirm publication, the reader gets the original task error. A retry already accepted by the broker can later replace that result.

The immediate retry path is verified on RabbitMQ. Use a single retry policy per task and a broker configuration that awaits publication. SQS FIFO requires separate per-attempt transport deduplication before using this retry path. [Taskiq middleware contract](https://taskiq-python.github.io/extending-taskiq/middleware.html)
