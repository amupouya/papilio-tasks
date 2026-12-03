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

Use the same extra to [store Taskiq schedules in JetStream KV](schedulers.md#persist-schedules-in-nats).

Use the [NATS Object Store result backend](results.md#store-results-in-nats-object-store) to retain results and progress in JetStream.
