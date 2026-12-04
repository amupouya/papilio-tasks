# Documentation

Start with the Taskiq broker guide to run a task locally or deliver it through RabbitMQ. Usage guides are added with completed capabilities and verified examples.

| Document | Scope |
| --- | --- |
| [Taskiq brokers](taskiq/brokers.md) | Install and run tasks with InMemory or RabbitMQ |
| [RabbitMQ producer with Dishka](taskiq/rabbit-dishka.md) | Share one producer across a sending application's requests |
| [Dishka in Taskiq workers](taskiq/dishka.md) | Resolve dependencies inside each task execution |
| [Taskiq schedulers](taskiq/schedulers.md) | Compose feature schedules and persist dynamic schedules in Redis |
| [Taskiq CLI](taskiq/cli.md) | Run workers and scheduler beats from installed applications |
| [Taskiq result backends](taskiq/results.md) | Configure result storage and read results by task ID |
| [Taskiq middleware](taskiq/middlewares.md) | Log task attempts and declare immediate retry policies |
| [Redis brokers](taskiq/redis.md) | Route modular tasks to Redis Lists, Pub/Sub channels or Streams |
| [NATS brokers](taskiq/nats.md) | Route modular tasks through Core NATS and JetStream |
| [Kafka broker](taskiq/kafka.md) | Route modular tasks to Kafka topics and select worker subscriptions |
| [ZeroMQ broker](taskiq/zmq.md) | Run modular tasks through one TCP publisher and subscriber |
| [Amazon SQS brokers](taskiq/sqs.md) | Select an adapter and route modular tasks to Standard and FIFO queues |
| [PostgreSQL broker](taskiq/postgresql.md) | Route modular tasks to PostgreSQL channels and configure their pools |
| [YDB broker](taskiq/ydb.md) | Route modular tasks to YDB topics and select worker subscriptions |
| [Azure Service Bus broker](taskiq/service-bus.md) | Route tasks to queues and topics and run workers on subscriptions |
| [Development and releases](development.md) | Verification, versions and package release |
