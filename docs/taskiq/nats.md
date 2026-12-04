# NATS brokers

Install the extra from the checkout and set `PAPILIO_NATS_URL` to a NATS server with JetStream enabled in both the worker and sender environments.

```bash
python -m pip install '.[taskiq-nats]'
```

Declare the feature tasks in `billing_tasks.py`.

```python
from papilio_tasks.taskiq.brokers.nats import NatsRouter

billing = NatsRouter(subject="papilio.jobs.billing")


@billing.task
async def invoice(invoice_id: str) -> None:
    print(f"Issued {invoice_id}", flush=True)
```

Compose the application and its native broker factory in `nats_app.py`.

```python
from functools import partial
from os import environ

from billing_tasks import billing
from papilio_tasks.taskiq.brokers.nats import NatsApp, PullBasedJetStreamBroker

factory = partial(
    PullBasedJetStreamBroker, environ["PAPILIO_NATS_URL"], stream_name="papilio_jobs"
)
nats = NatsApp(subject="papilio.jobs.billing", broker_factory=factory)
nats.include_router(billing)
```

Expose the broker in `nats_worker.py`.

```python
from nats_app import nats

broker = nats.worker(subject="papilio.jobs.*")
```

Send the task from `send_nats.py`.

```python
from asyncio import run

from billing_tasks import invoice
from nats_app import nats


async def main() -> None:
    async with nats.producer() as producer:
        await producer.send(invoice, invoice_id="INV-42")


if __name__ == "__main__":
    run(main())
```

Start `taskiq worker nats_worker:broker --workers 1`, then run `python send_nats.py`. The worker prints `Issued INV-42`.

## Configure subjects and delivery

A task-level `subject` overrides its router's subject, which overrides the app default. Publish subjects are concrete. A worker subscribes to an exact subject or a NATS wildcard pattern and registers the tasks that match it. Use the same composed routers across workers and the sender so they agree on task registrations and JetStream stream subjects. For native per-send options call `producer.kicker(invoice)` within the producer context. Any subject override needs a worker configured for that task. [NATS subjects](https://docs.nats.io/nats-concepts/subjects)

| Factory | Delivery |
| --- | --- |
| `NatsBroker` | Core NATS publishes to live subscriptions. Set a `queue` on the native factory to distribute tasks within a queue group. Start the subscribers before sending. |
| `PullBasedJetStreamBroker` | Pull-based durable consumers fetch stored messages. Apply native options such as `pull_consume_batch`. |
| `PushBasedJetStreamBroker` | The server delivers stored messages to a push subscription. Use a matching `queue` and durable name for replicas sharing a queue group. |

With JetStream, each app factory uses one stream for its task subjects. Set `stream_name` and optionally pass a native `StreamConfig` whose subjects cover all tasks. Leave stream subjects unset to use the registered destinations. Before deploying routes on new subjects, extend the existing stream to cover them. The app creates a durable consumer per worker filter by default. To bind a named consumer, set `ConsumerConfig(durable_name=...)` on the factory and use distinct names for distinct filters. Native consumer settings control acknowledgements and retries. [NATS JetStream consumers](https://docs.nats.io/nats-concepts/jetstream/consumers)

Enter `nats.producer()` once during a long-running sender's lifespan. It uses one connection for all app subjects and publishes JetStream tasks without creating a consumer. Finish outstanding sends before exiting the context.

Use the [NATS Object Store result backend](results.md#store-results-in-nats-object-store) to retain results and progress in JetStream.

## Schedule and retry NATS tasks

Add this task to `billing_tasks.py` on the same `billing` router.

```python
from papilio_tasks.taskiq import Cron, Retry


@billing.task(
    name="billing.close_day",
    subject="papilio.jobs.closing",
    schedule=Cron("0 2 * * *", offset="Asia/Tehran"),
    retry=Retry(2, on=(TimeoutError,)),
    labels={"feature": "billing"},
)
async def close_day() -> None:
    print("Closed billing day", flush=True)
```

Use the shared app to expose both entrypoints in `nats_worker.py`.

```python
from nats_app import nats

from papilio_tasks.taskiq.middlewares import SimpleRetryMiddleware
from papilio_tasks.taskiq.schedulers import Scheduler

broker = nats.worker(subject="papilio.jobs.*").with_middlewares(SimpleRetryMiddleware())
scheduler = Scheduler(nats.worker(subject="papilio.jobs.*"))
```

Run the worker with `papilio-tasks broker run nats_worker:broker` and beat with `papilio-tasks scheduler beat nats_worker:scheduler`. Beat publishes `close_day` on `papilio.jobs.closing` at 02:00 Tehran time. Use `Interval(seconds)` for a fixed cadence or `ScheduleRouter.add()` for a scheduled call that needs arguments. Start the Core NATS worker before beat so the subscription is active. For JetStream, use a stream that covers the task's subject. [Scheduler guide](schedulers.md) · [Retry middleware guide](middlewares.md#retry-selected-task-errors) · [Persist schedules in JetStream KV](schedulers.md#persist-schedules-in-nats)
