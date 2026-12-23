# Install Papilio Tasks

Papilio Tasks supports Python 3.11 through 3.14. Install it from PyPI into your application's Python environment.

## Create a virtual environment

On Linux or macOS, run these commands from your application directory.

```bash
python -m venv .venv
source .venv/bin/activate
```

On Windows PowerShell, activate the environment with `.\.venv\Scripts\Activate.ps1` after creating it. Use `py -m venv .venv` if your Windows installation exposes Python as `py`.

## Install an extra

For tasks that run in one Python process, install Taskiq with the in-memory broker.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

To send a task from one process and run it in another, install the extra for a shared transport. For example, install `taskiq-redis` for the [worker tutorial](taskiq/quickstart.md).

```bash
python -m pip install 'papilio-tasks[taskiq-redis]'
```

Verify the installed version and CLI from the same environment.

```bash
papilio-tasks --version
papilio-tasks --help
```

`python -m pip install papilio-tasks` installs the base package with the CLI entry point. Add a Taskiq extra to load brokers or run worker and beat commands. Extras install Python dependencies. Start the selected service separately or use an existing endpoint.

## Choose a transport

| Transport | Extra | Setup and first delivery |
| --- | --- | --- |
| In-memory | `taskiq` | [Run a task in the current process](taskiq/quickstart.md#run-a-task-in-memory) |
| RabbitMQ | `taskiq-rabbit` | [Exchanges, routing keys and worker queues](taskiq/brokers.md#compose-a-modular-rabbitmq-worker) |
| Redis standalone, Cluster and Sentinel | `taskiq-redis` | [Streams, lists and pub/sub](taskiq/redis.md) |
| NATS Core and JetStream | `taskiq-nats` | [Subjects and durable consumers](taskiq/nats.md) |
| Kafka | `taskiq-kafka` | [Topics and consumer groups](taskiq/kafka.md) |
| ZeroMQ | `taskiq-zmq` | [Publisher endpoints and worker subscriptions](taskiq/zmq.md) |
| Amazon SQS with Capo | `taskiq-sqs` | [Standard and FIFO queues](taskiq/sqs.md) |
| Amazon SQS with aiobotocore | `taskiq-aio-sqs` | [Standard and FIFO queues](taskiq/sqs.md) |
| PostgreSQL | `taskiq-postgresql` | [Channels and delayed jobs](taskiq/postgresql.md) |
| YDB | `taskiq-ydb` | [Topics and consumers](taskiq/ydb.md) |
| Azure Service Bus | `taskiq-service-bus` | [Queues and topic subscriptions](taskiq/service-bus.md) |

Combine extras when a project uses multiple services, such as a RabbitMQ worker with Redis results.

```bash
python -m pip install 'papilio-tasks[taskiq-rabbit,taskiq-redis]'
```

## Add integrations

| Extra | When to install it |
| --- | --- |
| `taskiq-dishka` | [Inject worker dependencies](taskiq/dishka.md) with a Dishka container |
| `taskiq-rabbit-dishka` | [Provide a RabbitMQ producer](taskiq/rabbit-dishka.md) to a sending application using Dishka |
| `taskiq-postgres-schedule` | [Store schedules in PostgreSQL](taskiq/schedulers.md#persist-schedules-in-postgresql) independently of the broker |
| `taskiq-all` | Install every supported Taskiq transport and schedule store in one environment. Add `taskiq-dishka` if needed. |

## Install FastStream

The development extra `faststream-results-redis` adds [result storage](faststream/results.md) independently of your choice of message broker.

For the [modular events tutorial](faststream/quickstart.md), install RabbitMQ, the CLI and subscriber injection.

```bash
python -m pip install 'papilio-tasks[faststream-rabbit,faststream-cli,faststream-dishka]'
papilio-faststream --help
```

The transport extras are `faststream-rabbit`, `faststream-redis`, `faststream-nats`, `faststream-kafka` for AIOKafka, `faststream-confluent` and `faststream-mqtt`. The two Kafka driver extras can be installed independently. Use `faststream-all` for all FastStream transports and the CLI. Add `faststream-outbox-postgresql` and `faststream-inbox-postgresql-dishka` for the [reliability tutorial](faststream/reliability.md).

## Install Celery

For the [modular Celery quickstart](celery/quickstart.md), install the Redis Lists and CLI extras.

```bash
python -m pip install 'papilio-tasks[celery-cli,celery-redis-list]'
papilio-celery --help
```

Choose a different [Celery transport extra](celery/quickstart.md#choose-a-broker-and-result-backend) to match your broker. The `celery-results-sqlalchemy` and `celery-results-s3` extras add result backends. Install `celery-gcpubsub` separately from `taskiq-ydb` because their upstream protobuf requirements conflict.
