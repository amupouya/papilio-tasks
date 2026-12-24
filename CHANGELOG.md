# Changelog

## 4.2.0

- Support Papilio CLI 0.2 alongside 0.1 so workers and the framework can be installed together.
- Read the [FastStream results guide](https://github.com/amupouya/papilio-tasks/blob/v4.2.0/docs/faststream/results.md) for a runnable example.

- Track individual FastStream sends with optional Redis results, progress and ordered bulk reads. Reuse an application-owned Papilio Redis client.

- Validate new Taskiq routes in one pass and preserve producer snapshots.
- Use native logging interfaces for FastStream and Celery CLI output.

- Share terminal banners and Rich log presentation through Papilio CLI while
  keeping native Taskiq, FastStream, and Celery command and logging behavior.

## 4.1.2

- Expose native Celery application, task, and Beat publishing options in editor completions.
- Type the native NATS connection and asyncpg pool options used by Taskiq result storage and scheduling.

## 4.1.1

### 🦋 The official Papilio Tasks launch

Papilio Tasks brings background jobs, event processing, and workflow orchestration to modular Python applications. Define jobs and subscribers inside the features that own them, then assemble those features with `app.include_router()` at application startup.

- ⚙️ **Taskiq** runs background jobs with typed results, retry policies, and schedules you can pause, resume, or move.
- 📡 **FastStream** sends typed events to independent subscribers. Its PostgreSQL Outbox and Inbox integrate with your application's transactions.
- 🔗 **Celery** runs feature-owned queues, native Canvas workflows, and recurring jobs with Beat.

Install the integration you want with `pip install 'papilio-tasks[taskiq]'`, `pip install 'papilio-tasks[faststream-rabbit,faststream-cli]'`, or `pip install 'papilio-tasks[celery-cli,celery-redis-list]'`. Each guide shows a working example and how to run it.

[Start learning Papilio Tasks](https://github.com/amupouya/papilio-tasks/blob/v4.1.1/docs/README.md)

Maintained by [@amupouya](https://github.com/amupouya). Thanks to the Taskiq, FastStream, and Celery communities whose work makes these integrations possible.

- Connect release announcements and private pull request alerts to [Papilio Relay](https://github.com/amupouya/papilio-relay).

## 4.1.0

- Add the [Celery quickstart](docs/celery/quickstart.md) for modular task routing, Canvas, Beat, and worker inspection with Redis.
- Compose feature-owned Celery tasks with transport-specific routers and `app.include_router()`. Select an optional broker profile for RabbitMQ, Redis Lists, Amazon SQS, PostgreSQL PGMQ, Confluent Kafka, Google Cloud Pub/Sub, or in-memory execution. Use native `delay()` and `apply_async()` to send tasks.
- Run Celery workers and Beat with `papilio-celery worker run module:app` and `papilio-celery scheduler beat module:app`. Use `papilio-celery native` for Celery's inspect, control, and monitoring commands. Interactive runs show the Papilio startup panel.
- Compose native Celery Canvas workflows and declare periodic tasks alongside feature tasks. Add optional support for RedBeat schedule edits, solar schedules, SQLAlchemy result storage, and Pydantic task validation.
- Install the optional `celery-gcpubsub` extra in a separate environment from Taskiq YDB. Their upstream protobuf requirements are incompatible.
- Add experimental ZooKeeper delivery with `celery-zookeeper`. The native ZooKeeper transport removes messages before execution, so a worker crash can lose an in-flight task.
- Add experimental Azure Storage Queues delivery with `celery-azure-storage-queues`. Kombu deletes messages from the queue before their tasks finish, including late-acknowledged tasks.
- Install the native Celery `s3://` result backend with `celery-results-s3`. Configure the bucket and optional endpoint on the Celery app.
- Install the native gevent worker pool with `celery-gevent` and select it with `papilio-celery worker run module:app --pool=gevent`. Apply Celery's pool setup before importing the application, including when its module is named `multi`.

## 4.0.0

- Add the [FastStream quickstart](docs/faststream/quickstart.md) and [reliability guide](docs/faststream/reliability.md) for modular subscribers, retry, Outbox and Inbox.
- Add `RabbitRetryQueue` for bounded delivery attempts and broker-managed dead lettering on RabbitMQ quorum queues. Verify native JetStream limits, Kafka offset redelivery, and Redis Streams pending delivery recovery.
- Document automatic FastStream retries, RabbitMQ delayed retry policies, and JetStream delayed acknowledgements. Export the native `NatsMessage` subscriber dependency from the NATS adapter.
- Run FastStream consumers and outbox relays with `papilio-faststream worker run` and `papilio-faststream outbox run`. Install the optional `faststream-cli` extra for the native runtime options.
- Show the Papilio startup panel in interactive FastStream worker and relay commands.
- Display native Taskiq and FastStream logs with readable level names and Rich tracebacks in interactive terminals. Preserve FastStream delivery context and explicit logging configurations.
- Attach native FastStream middleware with `app.add_middleware()`.
- Add optional FastStream middleware for subscriber deadlines and slow-message warnings.
- Add an opt-in PostgreSQL inbox that records consumer message IDs in the application's existing transaction, with an optional Dishka provider.
- Run the transport-specific FastStream app directly with the native CLI or an async context. Configure application-owned subscriber dependencies with `app.use_dishka(*providers)`.
- Run worker targets with `papilio-faststream worker run module:app` and access the configured native broker through `app.broker`. This replaces the draft FastStream `create_broker()` method and keeps middleware and Dishka with the worker application.
- Move Taskiq and FastStream Redis brokers into standalone `redis_list`, `redis_stream` and `redis_pubsub` packages. Each package exports its own app, router and producer. Replace Taskiq `RedisApp.lists(url, queue=...)` with `RedisListApp(url, queue=...)` and use the corresponding app and router for Streams or Pub/Sub. Prepare task argument metadata when opening a Taskiq producer.
- Add optional Dishka injection for FastStream subscribers. Each subscriber invocation gets its own request scope across the application's configured brokers.
- Add FastStream MQTT feature routers, typed producers and an optional Dishka provider. Relay PostgreSQL outbox records to MQTT 5 using QoS 1 acknowledgements.
- Add separate FastStream Redis List, Stream and Pub/Sub apps, routers, event types, producers and Dishka providers. Use a separate PostgreSQL outbox queue and relay for each of List and Stream.
- Add FastStream NATS feature routers and typed producers for Core NATS and JetStream, with an optional Dishka provider. Relay PostgreSQL outbox records to JetStream with publish acknowledgements.
- Add independent FastStream Confluent Kafka apps, consumer-group routers and typed producers. Relay existing Kafka outbox records with either installed Kafka driver.
- Add FastStream AIOKafka apps, consumer-group routers and typed producers. Relay PostgreSQL outbox events to Kafka using the stored topic, key and event ID.
- Add FastStream RabbitMQ feature routers, application-owned consumer brokers and typed producers, with an optional Dishka producer provider.
- Add an optional PostgreSQL outbox adapter for FastStream. Bind a writer to an existing SQLAlchemy session, write events in bounded batches, and relay stored destinations to RabbitMQ.
- Include the task duration and ID in the completion message emitted by `TaskLoggingMiddleware`. Use a compact startup panel.

### Migrate Redis broker imports

Replace `papilio_tasks.taskiq.brokers.redis.RedisApp.lists(url, queue=...)` with `RedisListApp(url, queue=...)` from `papilio_tasks.taskiq.brokers.redis_list` and replace `RedisRouter` with `RedisListRouter`. For Streams, use `redis_stream.RedisStreamApp` and `RedisStreamRouter`. For Pub/Sub, use `redis_pubsub.RedisPubSubApp` and `RedisPubSubRouter`. Keep the same task names and destinations for existing messages.

For FastStream Redis, import the matching app, event, router and producer from `papilio_tasks.faststream.brokers.redis_list`, `redis_stream` or `redis_pubsub`. Bind List and Stream relays to separate PostgreSQL outbox queues. Drain previously mixed outbox queues with the existing relay before switching to separate relay processes.

## 3.0.0

- Replaced the Taskiq application methods `worker()` and `scheduler()` with `create_broker()` and `create_scheduler()`. Call `create_scheduler()` when the application runs beat. The CLI continues to accept the configured broker and scheduler objects.
- Added direct standalone Redis app constructors for Streams, Lists and Pub/Sub.
- Added a Rich startup panel with a Papilio wordmark, command and target to the interactive Taskiq worker and beat commands.
- Render native Taskiq logs and tracebacks with Rich in interactive terminals. Preserve Taskiq's plain logging for redirected output and custom worker formats.

In the module used as the CLI target, replace `broker = app.worker()` with `broker = app.create_broker()` and `scheduler = app.scheduler()` with `scheduler = app.create_scheduler()`. Run `papilio-tasks broker run jobs:broker` for task execution and `papilio-tasks scheduler beat jobs:scheduler` for dispatching schedules, where `jobs` is your module name.

## 2.0.0

This release introduces the rewritten Taskiq integration. Import routers and applications from the selected broker package under `papilio_tasks.taskiq.brokers`. Include each router in the application before constructing workers, producer scopes or schedulers. Use `papilio-tasks broker run` and `papilio-tasks scheduler beat` for their respective processes. See the [Taskiq guides](docs/README.md) for installation and wire compatibility.

- Compose feature tasks with typed names, schedules, retry policies and labels on InMemory, RabbitMQ, Redis, NATS, Kafka, ZeroMQ, SQS, PostgreSQL, YDB and Azure Service Bus. Broker-specific routing stays with each adapter.
- Reuse one producer for the sending process lifespan. Use selectable extras for each transport, both SQS implementations, and the complete Taskiq stack.
- Run cron, interval and one-time schedules. Read, pause, resume, move and delete persisted records by ID through `papilio_tasks.taskiq.schedulers` with managed Redis, NATS KV, PostgreSQL and YDB sources.
- Retry matching errors immediately, through native transport delays where supported, or with a persistent schedule source. Attempts preserve the logical task ID. SQS FIFO uses a stable deduplication ID per attempt.
- Preserve the original task error when retry handoff is unconfirmed. Beat retries failed sends and retries cleanup separately after confirmed publication. Structured logs report execution and handoff outcomes.
- Resolve Dishka dependencies per execution, including retries. Register a provided service's method with `service_task()`, or share a RabbitMQ producer through an application-scoped provider.
- Retrieve typed results from InMemory, Redis, NATS Object Store, S3, PostgreSQL and YDB. PostgreSQL and YDB schedules and results retain their documented native record formats.
- Reuse task identity and dependency metadata across scheduling calls and startup hooks. Explicit registration remains the application composition API.

Before upgrading an existing deployment, preserve the registered task names, wire arguments, destinations and source configuration used by pending records. Follow the [wire compatibility guide](docs/taskiq/brokers.md#keep-task-messages-compatible) and the [schedule source guides](docs/taskiq/schedulers.md) for the applicable transports.

## 0.1.0.dev1

- Added opt-in installation for Taskiq, FastStream and their documented backend profiles.
- Added bilingual quickstarts, a learning guide and theme-aware branding.
- Added CI for lint, formatting, strict type checking, packaging and isolated installs.

## 0.1.0.dev0

- Established the typed package layout for the Taskiq and FastStream integrations.
