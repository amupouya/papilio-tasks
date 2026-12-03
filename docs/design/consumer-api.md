# Sending and executing work

**Implementation status.** The checkout implements the Taskiq producer contract (`job`, `Jobs.enqueue` and `Jobs.wait_result`). The Taskiq worker router, injection and discovery described below are implemented. The Events examples remain proposals for the next major version. The released 1.x API is documented in the README. The two examples use an application-owned `PriceService` for business behavior. Each numbered call site belongs to the role described in its heading.

## 1. Submit a job and read its result

The producer distribution can contain just the sending contract. The stable job name identifies the worker operation. Its input is a catalog ID and its output is the number of updated prices.

```python
# prices/infra/scheduler.py
from papilio_tasks.taskiq import job

refresh_prices = job("prices.refresh", payload=int, result=int)
```

The API process receives a configured `Jobs` client from composition. Enqueue returns the execution ID after broker acceptance. A caller in another process can use the same declaration and ID to read the typed result from the configured result backend.

```python
from papilio_tasks.taskiq import Jobs

from prices.infra.scheduler import refresh_prices


async def submit(jobs: Jobs, catalog_id: int) -> str:
    job_id = await jobs.enqueue(refresh_prices, catalog_id)
    return job_id


async def read_count(jobs: Jobs, job_id: str) -> int:
    count = await jobs.wait_result(refresh_prices, job_id, timeout=5)
    return count
```

Only the worker distribution needs the handler and the application service. The router matches the declared payload and return type. Dishka supplies the keyword-only service for this execution. A caller can also call `await refresh(17, prices=service)` directly and get an integer.

```python
# prices/tasks/scheduler.py
from papilio_tasks.taskiq import Inject, Router

from prices.infra.scheduler import refresh_prices
from prices.services.prices import PriceService

router = Router()


@router.task(refresh_prices)
async def refresh(catalog_id: int, *, prices: Inject[PriceService]) -> int:
    count = await prices.refresh(catalog_id)
    return count
```

At the worker entrypoint, supply the broker, the package roots containing capabilities, and the providers for their services. For example, with `from papilio_tasks.taskiq import create_worker`, call `create_worker(broker, modules=["prices"], providers=[price_provider])` and give the returned broker to the native Taskiq worker. Assembly opens no connections. Startup and shutdown belong to the runner. Discovery selects `tasks/scheduler.py` or a `tasks/scheduler/` package under those roots. Alternatively pass `routers=[router]`. Including the same router both ways registers its handlers once. Conflicting job names fail during assembly.

A worker error must reach the result reader as a failure. A wait timeout ends that wait and leaves the submitted job alone. The result backend determines retention and progress support. Listing runs requires a storage capability that can list them. An optional HTTP integration can expose these reads with the application's chosen access policy.

## 2. Publish an event directly or through an outbox

The event payload lives with the capability that defines it. The sending declaration owns its subject, stream and durable outbox key. This example uses a class because these three values describe the same publication.

```python
# prices/domain/models.py
from pydantic import BaseModel


class PriceChanged(BaseModel):
    product_id: int
    revision: int
```

```python
# prices/infra/events.py
from papilio_tasks.faststream.nats import JetPublisher

from prices.domain.models import PriceChanged


class PriceChanges(JetPublisher[PriceChanged]):
    subject = "prices.changed"
    stream = "PRICES"
    outbox_key = "prices.changed"
```

Choose the send operation at the call site. Use direct publication for a ready event. When delivery depends on a database change, write the event inside the caller's existing transaction using a writer bound to that same session.

```python
from papilio_tasks.faststream import Events
from papilio_tasks.outbox import OutboxWriter

from prices.domain.models import PriceChanged
from prices.infra.events import PriceChanges


async def announce(events: Events, event: PriceChanged) -> None:
    await events.publish(PriceChanges, event)


async def record_change(outbox: OutboxWriter, event: PriceChanged) -> None:
    await outbox.append(PriceChanges, event)
```

A rollback removes the pending event with the business write. After commit, the relay resolves the stored key to the publication and forwards the original event ID. The consumer owns its subscription identity and receives its dependencies separately from the wire payload.

```python
# prices/tasks/events.py
from papilio_tasks import Inject
from papilio_tasks.faststream.nats import Router

from prices.domain.models import PriceChanged
from prices.infra.events import PriceChanges
from prices.services.prices import PriceService

router = Router()


@router.subscriber(PriceChanges, durable="prices_apply")
async def apply(event: PriceChanged, *, prices: Inject[PriceService]) -> None:
    await prices.apply_revision(event.product_id, event.revision)
```

The service owns the effect of applying a revision twice. A handler that needs the event ID or broker-supported delayed redelivery can request delivery context. Ordinary successful handlers only declare the dependencies they use.

## What assembly and discovery supply

| Role | Configuration and ownership |
| --- | --- |
| Producer | Select the transport and sending roots. The process owns the connected client. Declarations contain metadata and can be used by two separately configured apps. Sending requires no worker package. |
| Job worker and scheduler | The worker discovers or explicitly includes execution routers and supplies providers. Each attempt gets its own execution scope. The scheduler binds recurring declarations to its configured schedule source. |
| Event worker and relay | The worker discovers subscription routers and owns the consumption lifecycle. The relay needs publication declarations and outbox storage. A producer can publish without starting either. |

The important API choice for review is the receiver of the send call. An injected `jobs` or `events` object identifies **which app's connection** to use. The declaration identifies **what to send**. This supports independent apps and keeps direct testing of the execution function simple.

## Integration packages and next steps

Use `papilio_tasks.taskiq` and `papilio_tasks.faststream` as the public import locations for their respective integrations. Each initializer exports the supported local and upstream names explicitly. Within an integration, `schemas/` owns declarations and `services/` owns operations. Add `tools/` for independent helpers and decorators, and `infra/` for transport-specific wiring when needed. A router owns its registration decorator. Move behavior to `shared/` when both integrations use the same contract.

1. Taskiq producer and result reader. Inject a configured broker into `Jobs`; its owner manages its lifetime. The worker can use the existing scheduler router with the declaration's name and payload.
2. Taskiq worker registration, scoped injection and scheduler discovery through the new public path.
3. FastStream publication, consumer routers and independent discovery, followed by durable delivery and compatibility with pending outbox records.

## Evidence and acceptance

- The 1.x [task reference](../../papilio_tasks/infra/taskiq/functions.py) sends through a bound task. Taskiq 0.12.6 can already construct an outbound message from a task name, broker and result type. A local probe captured its encoded name, argument and execution ID without registering a worker function. Cross-process delivery remains an implementation acceptance test.
- Exercise a producer installed without the worker package, a separate worker, and result lookup by ID from a fresh client. Check the installed wheel's typing for the payload, handler result, inferred result and injected arguments. Run two apps against independent destinations and close them separately.
- Exercise direct JetStream publication and outbox publication separately. With real storage and transport, verify rollback, commit, relay restart, redelivery and a pending record from the released version, preserving its key, payload and event ID. The current [writer](../../papilio_tasks/apps/outbox/writer.py) and [key registration](../../papilio_tasks/apps/outbox/application.py) define the compatibility fixture.
