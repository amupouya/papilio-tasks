# Send tasks, run workflows, and read results

Start with the worker and two feature modules from the [Celery quickstart](quickstart.md). Keep task declarations in each feature and configure connections and result storage on the app. A separate sending process imports `jobs.app` to register the same names and routes.

## Choose a send method

With the quickstart worker running, start Python from the directory with `jobs.py`.

```python
from billing import total_cents
from jobs import app

with app:
    sent = total_cents.delay(125, 3)
    print(sent.id)
    print(sent.get(timeout=10))
```

The result is `375`. Use `apply_async()` to set native send options, such as a `countdown`, `expires`, or an explicit `queue`. For a named task, use `app.send_task()` with its registered name. Keep names stable when rolling out new workers with existing queued messages. [Celery Calling API](https://docs.celeryq.dev/en/stable/userguide/calling.html)

```python
with app:
    sent = total_cents.apply_async((125, 3), queue="reporting", countdown=2)
    print(sent.get(timeout=10))
```

The example's worker consumes `billing` and `reporting`. The task registration controls which task code runs, and the queue setting controls where the worker receives the delivery.

## Compose workflows

The [quickstart chain](quickstart.md#run-a-worker-and-send-a-workflow) passes the calculation result from `billing.total_cents` to `reporting.format_total`. Use `group` to compute independent totals in parallel, and use `chord` to run a callback with all their results.

Add this task to `reporting.py` and restart the worker so it registers the new task.

```python
@router.task()
def format_batch(totals: list[int]) -> str:
    return f"Batch total: {sum(totals)} cents"
```

Run the following from the sender environment.

```python
from papilio_tasks.celery.canvas import chord, group

from billing import total_cents
from jobs import app
from reporting import format_batch

with app:
    subtotals = group(total_cents.s(125, 3), total_cents.s(250, 1))
    batch = chord(subtotals, format_batch.s()).apply_async()
    print(batch.get(timeout=10))
```

The callback returns `Batch total: 625 cents`. Use a result backend with chord support and retain results from all header tasks. The Redis result backend in the quickstart supports this flow. When a header task fails, Celery records the chord failure and leaves the other header tasks able to finish. [Celery Canvas](https://docs.celeryq.dev/en/stable/userguide/canvas.html)

## Read and keep results

Pass the result backend URL as `backend=` on the app. Use the original `AsyncResult` or load a stored result with `app.AsyncResult(task_id)`. Use `get(timeout=...)` for a bounded wait. The result backend controls retention and how exceptions are reconstructed. Call `forget()` when you no longer need a stored result and the selected backend supports deletion.

| Backend | Configuration |
| --- | --- |
| Redis | Use `backend=redis_url` with the Redis Lists extra. |
| SQLAlchemy | Install `celery-results-sqlalchemy` and set a `db+` URL with the driver for the selected database. |
| S3 | Install `celery-results-s3`, set `backend="s3://"`, and configure `s3_bucket`, `s3_region`, and the storage credentials. |
| RabbitMQ RPC | Set `backend="rpc://"`. The initiating client reads its reply. Use a chord-compatible backend for chords. |

[Celery result backend configuration](https://docs.celeryq.dev/en/stable/userguide/configuration.html#task-result-backend-settings)

## Retry and bound failures

Set native options on `@router.task()` for the task that owns the policy. `autoretry_for` selects exception types eligible for automatic retry, `retry_backoff` spaces attempts, and `retry_kwargs` can limit `max_retries`. For a bound task, use `self.retry(exc=error)` when the task itself is responsible for making the retry decision. Keep effects safe to repeat and give external I/O a timeout. [Celery task retry options](https://docs.celeryq.dev/en/stable/userguide/tasks.html#retrying)

Use `time_limit` or `soft_time_limit` for task execution limits and `rate_limit` for the worker's per-task processing rate. The default prefork pool supports soft time limits. See the [worker-loss examples](quickstart.md#recover-from-a-lost-worker-process) for native acknowledgement and retry behavior on RabbitMQ and Redis. [Celery concurrency modes](https://docs.celeryq.dev/en/stable/userguide/concurrency/index.html)

Install `celery-pydantic` when a worker task uses `pydantic=True`. Send JSON-compatible values that match the model fields. The worker validates the arguments and serializes model results according to Celery's Pydantic task options. [Celery local validation with Pydantic](https://docs.celeryq.dev/en/stable/userguide/tasks.html#argument-validation-with-pydantic)

For example, add this task to `billing.py` after importing `BaseModel` from `pydantic`. Restart the worker with `celery-pydantic` installed.

```python
class InvoiceInput(BaseModel):
    cents: int


@router.task(name="billing.validated_total", pydantic=True)
def validated_total(invoice: InvoiceInput) -> int:
    return invoice.cents
```

With `jobs.app` loaded in the sender, run `app.send_task("billing.validated_total", args=({"cents": 375},)).get(timeout=10)`. The result is `375`. A value that fails validation makes the task fail, with the validation details in the worker traceback.
