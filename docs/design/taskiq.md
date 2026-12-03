# Modular Taskiq integration

Design proposal for the rebuild. The examples describe the intended public experience. The current development package only implements named submission through Job.

## One task in a feature module

A feature owns its executable tasks. A developer declares the task once, beside the feature. Papilio binds the declaration to the selected application's native broker at startup.

```python
# shop/prices/tasks.py
from papilio_tasks.taskiq import FromDishka, Router

from .service import PriceService

router = Router()


@router.task(
    "prices.refresh",
    schedule={"cron": "*/5 * * * *", "kwargs": {"catalog_id": 17}},
)
async def refresh_prices(catalog_id: int, prices: FromDishka[PriceService]) -> int:
    count = await prices.refresh(catalog_id)
    return count
```

An ordinary task uses the same decorator with just its stable name. Here the schedule supplies the catalog ID for each timed invocation. An immediate invocation can supply a different ID. In both paths the worker resolves the service. `FromDishka` is the public Dishka annotation re-exported by Papilio. Developers can put message arguments first and injected services after them without a keyword-only separator. The router applies the official Dishka injection decorator to the worker binding automatically. Worker setup installs the Dishka middleware once with the application's container.

The decorator records a declaration on its router. Discovery includes that router once in each participating runtime. For fixed schedules, accept one typed schedule mapping or a sequence for several triggers. Normalize the single mapping into Taskiq's native schedule label during binding. Each entry supplies exactly one of `cron`, `interval` or `time`, plus any required message arguments. Check these arguments against the message signature at startup, including attempts to supply a dependency. Beat reads the registered labels and sends due messages. The worker starts a fresh execution scope on delivery. A schedule created from an API request later in the day uses a writable source through the publishing adapter in that feature's infra. Use durable storage for a one-time run that must survive a scheduler restart.

The stable name belongs to the wire contract. The original handler remains callable with an explicit service in a test. In the same application, submitting the task should take only its business arguments and yield the native typed execution handle. For a separately distributed producer, offer named submission. The sender supplies a shared typed contract only when its application needs static cross-distribution checks. The existing generic Job declaration should not be required for ordinary local tasks. Retire or revise that prototype after the replacement has demonstrated both producer paths.

The first implementation must prove that a static checker accepts the correct payload, rejects a bad one, infers the result, and keeps injected arguments out of the sender's signature. Python's ParamSpec alone cannot subtract arbitrary injected parameters. Evaluate that case before committing to a send decorator or advertising an inferred signature.

## One composition point per application

```python
# shop/runtime.py — proposed assembly with application-selected inputs
app = TaskiqApp(
    modules=["shop"],
    broker=broker,
    result_backend=results,
    schedule_sources=sources,
    middlewares=middlewares,
    providers=providers,
)
```

Only the broker and the application roots are needed for a worker using discovery. The remaining settings are optional. A preconfigured native broker keeps its settings. Configuration conflicts with an explicitly supplied component are reported during assembly. Provide short, tested configuration paths for common deployments while accepting compatible native instances and extensions. Installing one optional broker must keep unrelated transports optional.

- **Worker.** At startup discover routers in each capability's `tasks.py` or the agreed `tasks/scheduler.py` entrypoint when tasks form a package under the configured roots. Collect its routers, resolve registrations once, bind Taskiq handlers and install scoped DI. Repeated discovery or explicit inclusion of the same router is safe. Report duplicate stable names, missing modules and broken imports before accepting work.
- **Scheduler (beat).** Use Taskiq's scheduler and its sources. Static schedules beside discovered task declarations use the native label source. Dynamic schedules use the configured writable source. Allow a custom native scheduler factory when the deployment needs different dispatch behavior. Discover the same task declarations for static schedules, without constructing execution-scoped services. The scheduler process owns dispatch of due jobs; the worker owns execution.
- **Producer.** Open only the selected send and result components. A named send needs neither application discovery nor worker dependencies. A send-only process starts no worker or scheduler.
- **Ownership.** The runtime that opens a connection or scope closes it. Keep bindings per application and give each execution attempt fresh scoped dependencies. Two applications can use the same declaration with different brokers. Starting a worker must never silently start a second beat.

## Capability and native owner

| Capability under papilio_tasks/taskiq/ | Consumer responsibility | Integration responsibility |
| --- | --- | --- |
| router/, worker/ | Declare handlers and select application roots | Automatic discovery, manual inclusion for explicit composition, registered native tasks, DI and lifecycle |
| job/ | Choose the work and supply its arguments | In-app typed submission, independent named send, direct invocation, IDs, labels and native result handles |
| broker/ | Choose transport, connection and destinations | Preserve native routing and acknowledgement behavior. Verify memory, RabbitMQ, Redis Streams, Kafka and JetStream individually. Accept other compatible AsyncBroker instances. |
| result/ | Choose storage, retention or fire-and-forget | Use the broker's result backend for readiness, wait, value, failure, progress and lookup by ID according to backend capabilities. Paginated execution history needs an optional store that supports enumeration. |
| schedule/ | Declare a one-time, interval or cron schedule, or request one at runtime | Connect static and dynamic sources, timezone, listing, removal and independent beat lifecycle. Support multiple sources with explicit ownership of writable schedules. |
| retry/ | Select eligible errors and an attempt limit; optionally set delay, backoff and jitter | Use supported native retry middleware and durable rescheduling where required. Keep one retry owner per task, preserve identity and surface final failure. |
| middleware/ | Supply native middleware or enable an integration | Preserve order and native send, execution and error hooks. Allow independent monitoring and trace propagation. Install an integration once per runtime. |

These are capability boundaries. Create a directory when implementing its feature. Expose useful names from the feature initializer and selected common names from the Taskiq initializer. A simple re-export is enough when the upstream component already meets the contract. The feature inventory also covers optional HTTP job inspection and observability.

Compatibility with a native interface and verified support for a particular backend are separate claims. Record verified operations per backend. For example, a readable schedule source can supply due jobs while creation and deletion require a writable source. Choosing a Kafka broker does not choose result storage. Multiple scheduler replicas require source-appropriate coordination before making a single-dispatch guarantee.

## Delivery order

1. **One vertical task.** Discover a router, send a typed payload, inject a service in a real worker, retrieve the result and call the handler directly. Verify both same-app and independent producers. Include a fixed schedule on that same declaration and verify beat can dispatch the declared payload to the worker. Cover a task with no schedule, direct calls and positional or named business arguments followed by multiple injected services. Test isolated runtimes and startup errors. This step decides the common send API.
2. **Replaceable transport and result storage.** Start with memory for tests and Redis for cross-process delivery. Exercise the same consumer contract with RabbitMQ, Kafka and JetStream. Check independence of broker, result backend and optional installations.
3. **Schedules and beat.** Cover static cron and interval, one-time and runtime schedules, writable and read-only sources, restart and multiple sources. Check timezone handling and one due schedule reaching the intended worker.
4. **Retry and middleware.** Exercise eligible and ineligible failures, fresh attempt scopes, delayed recovery after restart, terminal errors, middleware ordering and cancellation.
5. **Inspection and operations.** Result and progress inspection, optional execution history and HTTP access, telemetry, runnable documentation and distribution tests.

Measure startup discovery separately from steady-state submission and execution. Compare native Taskiq with Papilio on the same transport, payload, concurrency, middleware and durability settings. Track throughput, tail latency, memory and idle scheduler traffic. Keep module scanning, signature inspection, DI binding and connection setup out of per-message work. Keep result/history writes and monitoring opt-in where semantics permit.

Native references: [Taskiq architecture](https://taskiq-python.github.io/guide/architecture-overview.html), [execution](https://taskiq-python.github.io/guide/getting-started.html), [scheduling](https://taskiq-python.github.io/guide/scheduling-tasks.html), [dependencies](https://taskiq-python.github.io/guide/state-and-deps.html).

The worker binding uses the [official Dishka integration for Taskiq](https://dishka.readthedocs.io/en/stable/integrations/taskiq.html).
