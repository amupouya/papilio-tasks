# Papilio Tasks documentation

Keep task definitions, destinations, and retry or schedule declarations with the features that own them. Compose the feature routers with `app.include_router()`. Use the resulting application to send jobs, run a worker, or run beat.

## Get started

1. [Install Papilio Tasks](installation.md) in a virtual environment and choose a broker extra.
2. [Run your first task](taskiq/quickstart.md#run-a-task-in-memory) in one Python process.
3. [Run a Redis worker](taskiq/quickstart.md#send-a-task-to-a-separate-worker) and read the result from a separate sender.
4. [Add a second feature with a recurring task](taskiq/quickstart.md#run-a-recurring-task-with-beat) and see both features share the worker.
5. [Give features their own queues](taskiq/brokers.md#compose-a-modular-rabbitmq-worker), then split off a priority worker without moving task definitions.

## Build with Taskiq

| I want to… | Guide |
| --- | --- |
| Keep task definitions with each feature | [Compose routers and route tasks to RabbitMQ queues](taskiq/brokers.md#compose-a-modular-rabbitmq-worker) |
| Execute tasks without an external service | [Compose local tasks with `InMemoryApp`](taskiq/brokers.md#compose-local-task-modules) |
| Run jobs on a schedule or change a schedule at runtime | [Declare, add, pause, resume, and reschedule jobs](taskiq/schedulers.md) |
| Look up a job by ID | [Configure results, wait for a value, and surface task errors](taskiq/results.md) |
| Retry transient failures or see task outcomes in logs | [Run a real retry locally](taskiq/middlewares.md#see-a-task-retry-locally) |
| Share a database client or another service with tasks | [Inject dependencies into tasks and service methods](taskiq/dishka.md) |
| Send from another application using Dishka | [Provide a RabbitMQ producer](taskiq/rabbit-dishka.md) |

## Build with FastStream

- [Track subscriber results and progress in Redis](faststream/results.md) with the development version.
- [Build a modular event application](faststream/quickstart.md) with one publisher, two feature routers, and Dishka.
- [Choose how failed events are retried](faststream/retry.md) with native acknowledgement, delivery limits, and broker delays.
- [Configure redelivery, Outbox and Inbox](faststream/reliability.md) and run the worker and relay as separate processes.

## Build with Celery

- [Run a modular Celery application](celery/quickstart.md) with feature queues, a Canvas workflow, Beat, and the Papilio CLI.
- [Configure a Celery broker](celery/brokers.md) and route tasks to its queues.
- [Send tasks, run workflows, and read results](celery/tasks.md) with native Celery options.
- [Schedule tasks with Beat and RedBeat](celery/scheduling.md) and change schedules at runtime.
- [Run and inspect Celery processes](celery/cli.md) from the Papilio CLI.

## Choose a broker

Each transport guide shows its installation extra, application configuration and first send. See the [complete extras table](installation.md#choose-a-transport) for the corresponding package names.

| Broker | Guide |
| --- | --- |
| In-memory | [Local execution, application composition and beat](taskiq/brokers.md#run-a-task-in-memory) |
| RabbitMQ | [Exchanges, queues and routing keys](taskiq/brokers.md#compose-a-modular-rabbitmq-worker) |
| Redis | [Streams, lists, pub/sub, Cluster and Sentinel](taskiq/redis.md) |
| NATS | [Core subjects and JetStream](taskiq/nats.md) |
| Kafka | [Topics and consumer groups](taskiq/kafka.md) |
| ZeroMQ | [Publish and subscribe over TCP](taskiq/zmq.md) |
| Amazon SQS | [Standard and FIFO queues](taskiq/sqs.md) |
| PostgreSQL | [Channels and delayed jobs](taskiq/postgresql.md) |
| YDB | [Topics and consumers](taskiq/ydb.md) |
| Azure Service Bus | [Queues and topic subscriptions](taskiq/service-bus.md) |

## Run and troubleshoot

- [CLI reference](taskiq/cli.md) covers worker and beat commands, module discovery, logging, concurrency and shutdown.
- [Troubleshooting](taskiq/troubleshooting.md) covers failed imports, tasks that never execute, missing results, and missed schedules.

[Project README](../README.md) · [فارسی](../README.fa.md) · [Changelog](../CHANGELOG.md) · [Contributing](../CONTRIBUTING.md)
