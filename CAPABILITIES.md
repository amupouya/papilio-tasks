# Papilio Tasks capabilities

Target capabilities for the rebuild.

## Jobs and scheduling

- Independent job submission, worker execution and direct local execution.
- Typed inputs and results for jobs with zero, one or multiple arguments, including batch payloads. Runtime dependencies remain separate from transmitted data.
- Execution IDs, result lookup from another process, bounded waiting, worker failures and progress where supported.
- Optional job inspection through HTTP, including paginated execution history where storage supports it, with caller-controlled access and retention.
- Immediate, one-time, interval and cron execution. Declared recurring schedules and schedules created at runtime.
- Schedule creation, lookup, removal and a complete inventory of declared and persisted schedules. Independent choices of schedule storage and result storage.
- Execution retries with bounded attempts, eligible errors, fixed delay or capped backoff and optional jitter. Support for deferred retries and independently running workers and schedulers.
- In-process jobs and schedules for local use. Distributed jobs on RabbitMQ, Redis Streams, Kafka and NATS JetStream.
- Transport-specific routing and provisioning, including RabbitMQ queues, Redis streams and consumer groups, Kafka topics and JetStream subjects and durable pull consumers. Independent choices of publication destination and worker subscription where supported.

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
