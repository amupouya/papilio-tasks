# Changelog

## Unreleased

- Reused scheduled task identities and Dishka setup metadata across repeated lookups and startup hooks.
- Logged confirmations for direct retry, schedule storage and managed beat dispatch with task identity and retry number.
- Added typed InMemory task declarations and local beat execution. Local runtimes drain retries before shutdown.
- Added typed Service Bus task options and a sending-only beat broker for included queues and topics.
- Added typed names, recurring schedules, retry policies and labels to YDB task declarations.
- Added typed names, recurring schedules, retry policies and labels to PostgreSQL task declarations.
- Added typed schedules and retry policies to both SQS adapters. Retry publications use per-attempt FIFO deduplication and await SQS acceptance.
- Added typed ZeroMQ task options and a scheduler factory that waits for a worker subscription before dispatch.
- Added typed names, recurring schedules, retry policies and labels to Kafka task declarations.
- Added typed names, recurring schedules, retry policies and labels to Core NATS and JetStream task declarations.
- Added typed names, recurring schedules, retry policies and labels to Redis task declarations.
- Kept due persisted retries eligible after beat publication failures and retried cleanup after confirmed publication.
- Added lookup, reschedule, pause and resume for YDB schedules while retaining native Taskiq UUID keys and readable records.
- Added lookup, reschedule, pause and resume for PostgreSQL schedules using the existing UUID keys and JSONB table.
- Added schedule management to Redis Cluster, Redis Sentinel and legacy standalone key-based sources.
- Added schedule management to standalone Redis list sources with atomic record and index updates.
- Added lookup, reschedule, pause and resume for NATS KV schedules through `papilio_tasks.taskiq.schedulers`.
- Added `service_task` to register a Dishka-provided instance method with its typed arguments for producers and schedules.
- Added typed RabbitMQ retry declarations and Taskiq-backed immediate and delayed retry modes with the original error preserved when handoff cannot be confirmed.
- Added inline cron and interval schedules, explicit task names and native labels to RabbitMQ routers.
- Added structured logging for Taskiq attempts with task identity, duration and outcome.
- Added opt-in immediate Taskiq retries with worker-local exception policies and the original error preserved when publication cannot be confirmed.
- Removed the empty Taskiq worker and router namespaces. Worker commands live in `taskiq.cli`, and routers are exposed by each broker package.
- Fixed recovery of overdue Redis list schedules with colon-delimited prefixes.
- Fixed YDB worker startup when a concurrently declared topic is temporarily absent from schema reads.
- Added YDB result storage for native UUID and Utf8 records with bounded query sessions and detached reads.
- Added PostgreSQL result and progress storage with the native schema and bounded asyncpg pools.
- Added Amazon S3 result storage for the Capo and aiobotocore Taskiq adapters, retaining their native object keys and records.
- Added NATS Object Store result storage with bucket configuration and metadata-only readiness checks.
- Added a typed Taskiq result reader with bounded waits and native InMemory and Redis result backends.
- Added the `papilio-tasks` CLI for workers and scheduler beats with native Taskiq options.
- Added YDB schedule storage with native UUID records and startup that preserves pending schedules.
- Added PostgreSQL schedule storage with native UUID records, reusable asyncpg pools and row-version-aware one-time cleanup.
- Added a NATS JetStream KV schedule source with live revision reads and revision-aware one-time cleanup.
- Added Redis Cluster and Sentinel schedule sources that read native Taskiq key-based records.
- Added modular Taskiq schedules for cron, interval and one-time triggers, with dynamic standalone Redis sources.
- Added opt-in Dishka execution dependencies for Taskiq workers and typed publishing signatures for injected tasks.
- Added Azure Service Bus queue and topic routing, reusable senders and subscription workers.
- Added modular YDB topic routing, reusable topic writers and topic-filtered workers.
- Added PostgreSQL task routing by channel, scoped asyncpg pools and channel-specific worker registration.
- Added independent Capo and aiobotocore SQS adapters with modular Standard and FIFO routing, queue-filtered workers and scoped producers.
- Added modular ZeroMQ task registration, worker subscription readiness and scoped socket cleanup.
- Added modular Kafka topic routing, native topic overrides and process-owned producer and consumer lifecycles.
- Added modular subject routing for Core NATS and JetStream pull and push consumers.
- Added Redis Cluster and Sentinel broker variants with native routing and Sentinel discovery cleanup.
- Added modular routing for standalone Redis Lists, Pub/Sub and Streams with one producer broker per sending scope.
- Added modular InMemory task registration and scoped local execution with typed native task handles.
- Added RabbitMQ task routers with application defaults, per-router exchanges and queues, task queue overrides, and typed producer sends.
- Exposed the native Taskiq InMemory and RabbitMQ brokers with their own optional installation extras and real delivery checks.
- Added an optional Dishka provider that shares a RabbitMQ producer across requests and closes it with the application container.
- Added import-safe namespaces for Taskiq brokers, worker, CLI, result backends and scheduler sources.
- Redesigned the bilingual README headers with a live CI badge and release links.
- Added contributor guidance and a Taskiq design backlog. Usage guides will ship with their capabilities.
- Separated packaging checks from mock-based unit and real-service integration test suites.
- Added manual tag-based publication of verified distributions to PyPI and GitHub Releases.

## 0.1.0.dev1

- Added opt-in installation for Taskiq, FastStream and their documented backend profiles.
- Added bilingual quickstarts, a learning guide and theme-aware branding.
- Added CI for lint, formatting, strict type checking, packaging and isolated installs.

## 0.1.0.dev0

- Established the typed package layout for the Taskiq and FastStream integrations.
