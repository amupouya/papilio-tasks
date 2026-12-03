# Papilio Tasks capabilities

Target capabilities for the rebuild.

## Taskiq

[Modular integration design](docs/design/taskiq.md)

### Job declaration and submission

- Stable job identity and typed arguments and return values. Support jobs with zero, one or multiple arguments, keyword arguments, and jobs that accept a batch. Preserve direct local invocation and its ordinary return value.
- Submission by a producer that can run independently of the worker and its dependencies. Broker acceptance, execution completion and result availability are distinct outcomes.
- Generated or caller-supplied execution IDs, labels and transport-supported per-submission routing. Preserve execution identity and metadata through the supported retry and tracing paths.
- Surface publication failures to the sender. A timeout after sending can leave acceptance unknown.

### Worker execution and discovery

- Explicit registration and role-specific discovery of module-owned jobs and schedules. Detect conflicting stable names and invalid handler contracts before consuming work.
- Inject execution-scoped dependencies independently of serialized arguments. Support multiple dependencies and independent worker instances. Direct invocation accepts explicitly supplied dependencies.
- Independent worker processes, ordered startup and shutdown, and resource cleanup on success, failure and cancellation. Configurable worker count, concurrent work, prefetch and shutdown bounds.
- Preserve native worker controls for input parsing, acknowledgement timing, and execution of synchronous work when the selected runtime supports them.

### Scheduling

- Immediate submission, execution at a specified date and time, interval schedules and cron schedules with time-zone support.
- Recurring schedules declared with the application and schedules added at runtime. Identify, inspect and remove persisted schedules where the selected source is writable. Removing a future schedule and cancelling an already submitted execution are separate capabilities.
- Inspect the combined inventory of declared and stored schedules. Support process-local schedules for tests and persistent schedules across process restarts. Allow multiple compatible schedule sources.
- Operate the scheduler independently of workers. Share a configured scheduling source for deferred retries where appropriate. Schedule storage and job-result storage can be chosen independently.

### Results, progress and inspection

- Readiness checks, result retrieval by execution ID from a separate process, and bounded waits. Timing out a wait leaves execution under worker control.
- Preserve successful values, including an empty result, and expose worker errors, captured logs and execution time when the result backend supplies them.
- Report and read progress where supported. Configurable result retention and operation without result storage for fire-and-forget workloads.
- Optional HTTP access for inspecting a known execution. Paginated execution history, filters and caller-controlled visibility when an execution store supports them. A result store with lookup by ID alone cannot enumerate all runs.

### Failure handling

- Bounded attempts, retryable exception selection, fixed delay and capped exponential backoff with optional jitter. Support immediate and deferred retries.
- Fresh scoped dependencies for each attempt, final result or failure reporting, and distinct handling of a failure while publishing the retry.
- Transport-specific acknowledgement and redelivery. A repeated delivery can repeat a business effect; broker acknowledgement and business transaction commit are separate outcomes.

### Transports and native extension points

- In-memory execution and process-local schedules for tests. Independently selectable RabbitMQ, Redis Streams, Kafka and NATS JetStream integrations.
- RabbitMQ queues and routing; Redis streams and consumer groups; Kafka topics and supported routing metadata; JetStream subjects, durable pull consumers and redelivery. Preserve independent publish destinations and worker subscriptions where available.
- Broker-specific queue declaration and inspection where supported. Preserve caller-configured native brokers, result backends and schedule sources.
- Native serialization, message formatting, ID generation, middleware and lifecycle hooks. Keep optional transport dependencies isolated.

### Operations and observability

- Independent command-line execution of workers and schedulers with access to their native runtime settings.
- Optional metrics and tracing for submission, queue-to-worker propagation, processing duration, failures and retry attempts. Correlate a job across processes by execution ID. Keep payloads and unbounded identifiers out of metric labels.
- Support local execution tests and independent producer, worker, scheduler and result-reader verification against actual transport and storage.

Native references: [Taskiq execution](https://taskiq-python.github.io/guide/getting-started.html), [Taskiq scheduling](https://taskiq-python.github.io/guide/scheduling-tasks.html), [Taskiq project](https://github.com/taskiq-python/taskiq).

## Events

- Independently running producers and consumers. Typed single and native batch publication and consumption where supported.
- RabbitMQ exchange, queue and routing-key delivery; Kafka topic, partition, key and consumer-group delivery; NATS Core subjects and queue groups; JetStream streams and durable consumers; Redis Pub/Sub channels, Lists and Streams.
- Transport-specific headers, correlation and event identities, routing options and delivery metadata. Transport-supported acknowledgement, rejection and redelivery, including delayed redelivery where available.
- Bounded per-delivery retry for selected failures, with per-attempt dependencies, delay, backoff and jitter. A capacity deferral and a failed execution have distinct outcomes.
- Publication after successful application work while preserving its return value. Ordered publication, subscription and failure hooks.
- Transport configuration and resource inspection or declaration where supported. Durability, acknowledgement and batch behavior follow the selected transport.

## Transactional delivery

- PostgreSQL outbox for single events and batches in the same transaction as the business change, with correct commit, rollback and savepoint behavior.
- Stable publication identities and continued delivery of existing pending outbox records, preserving payloads, headers and event IDs.
- Independent relay, recovery after interruption, at-least-once delivery, bounded retry and dead-letter archival.
- Queue-filtered, paginated dead-letter inventory, individual record details and deliberate atomic replay. Preserve correlation identity, delivery metadata and timer keys across replay; handle competing replay requests.
- PostgreSQL inbox for duplicate detection by consumer scope and message ID, including concurrent deliveries, transaction rollback and explicit cleanup. Atomic inbox, business write and outbox handoff.

## Cross-cutting capabilities

- Automatic discovery by process role and explicit registration. Early detection of conflicting declarations. Independent application instances and optional transport installations.
- Dependency injection for jobs, subscribers and hooks; execution-scoped resources, cancellation, startup failure and shutdown cleanup.
- Independent operation of workers, schedulers, producers, event consumers and durable relays. Command-line execution of worker, scheduler and event consumer roles.
- Optional tracing and metrics for publication, execution, retry, acknowledgement, inbox, relay and replay. Correlation across processes and batches; lag, freshness, failure and latency visibility; operational dashboards and alerts.
- Typed public contracts, isolated local testing, and independent verification against real brokers and durable storage.
