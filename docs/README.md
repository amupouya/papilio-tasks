# Learn Papilio Tasks

## Start here

1. [Run your first task in memory](taskiq/brokers.md#run-a-task-in-memory) and read the returned value.
2. [Schedule a local task](taskiq/brokers.md#schedule-and-retry-local-tasks) and see its execution and outcome logs.
3. [Run Redis worker and beat processes separately](taskiq/cli.md#run-a-worker-and-a-scheduler) to see how scheduled tasks reach a worker.

## Choose a broker

- [RabbitMQ](taskiq/brokers.md#compose-a-modular-rabbitmq-worker), [Redis](taskiq/redis.md), [NATS](taskiq/nats.md), and [Kafka](taskiq/kafka.md) show how to configure a broker and route tasks from feature modules.
- [ZeroMQ](taskiq/zmq.md), [Amazon SQS](taskiq/sqs.md), [PostgreSQL](taskiq/postgresql.md), [YDB](taskiq/ydb.md), and [Azure Service Bus](taskiq/service-bus.md) cover the corresponding transport setup and delivery examples.

## Build on the examples

- [Manage schedules](taskiq/schedulers.md) with feature routers and persistent schedule sources.
- [Read task results](taskiq/results.md) through a result backend.
- [Log outcomes and configure retries](taskiq/middlewares.md) with middleware.
- [Inject worker dependencies](taskiq/dishka.md) and [share a RabbitMQ producer](taskiq/rabbit-dishka.md) with Dishka.
