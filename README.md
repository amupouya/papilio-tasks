<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="600" alt="Papilio Tasks logo">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>Background jobs and schedules for modular Python applications.</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="GitHub Actions CI status" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?event=push"></a>
    <a href="CHANGELOG.md"><img alt="Version 3.0.0" src="https://img.shields.io/badge/version-3.0.0-087CFF?style=flat-square"></a>
    <a href="pyproject.toml"><img alt="Python 3.11+" src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white"></a>
    <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED?style=flat-square"></a>
  </p>
  <p>
    <a href="README.fa.md">فارسی</a> ·
    <a href="docs/README.md">Documentation</a> ·
    <a href="CONTRIBUTING.md">Contributing</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">Releases</a>
  </p>
</div>

## Project status

Version 3.0.0 provides the Taskiq integration for typed tasks, modular broker routing, persisted schedules and optional Dishka dependencies. [Learn Taskiq with Papilio Tasks](docs/README.md)

## Quickstart

Install the published Taskiq extra with pip.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

Save as `jobs.py`.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryBroker

broker = InMemoryBroker()


@broker.task
async def add_one(value: int) -> int:
    return value + 1


async def main() -> None:
    async with broker:
        job = await add_one.kiq(41)
        result = await job.wait_result(timeout=5)
        print(result.return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

Run `python jobs.py` to print `42`. For a separate worker and publisher, select a shared broker such as RabbitMQ or Redis. Install its extra with `python -m pip install 'papilio-tasks[taskiq-rabbit]'` or `python -m pip install 'papilio-tasks[taskiq-redis]'`. [Worker and beat commands](docs/taskiq/cli.md)

## Broker extras

Install the extra for your broker in your project's Python environment.

| Broker | Command |
| --- | --- |
| In-memory | `python -m pip install 'papilio-tasks[taskiq]'` |
| RabbitMQ | `python -m pip install 'papilio-tasks[taskiq-rabbit]'` |
| Redis standalone, Cluster and Sentinel | `python -m pip install 'papilio-tasks[taskiq-redis]'` |
| NATS Core and JetStream | `python -m pip install 'papilio-tasks[taskiq-nats]'` |
| Kafka | `python -m pip install 'papilio-tasks[taskiq-kafka]'` |
| ZeroMQ | `python -m pip install 'papilio-tasks[taskiq-zmq]'` |
| Amazon SQS (Capo) | `python -m pip install 'papilio-tasks[taskiq-sqs]'` |
| Amazon SQS (aiobotocore) | `python -m pip install 'papilio-tasks[taskiq-aio-sqs]'` |
| PostgreSQL | `python -m pip install 'papilio-tasks[taskiq-postgresql]'` |
| YDB | `python -m pip install 'papilio-tasks[taskiq-ydb]'` |
| Azure Service Bus | `python -m pip install 'papilio-tasks[taskiq-service-bus]'` |

See the broker guides for [Redis](docs/taskiq/redis.md), [NATS](docs/taskiq/nats.md), [Kafka](docs/taskiq/kafka.md), [ZeroMQ](docs/taskiq/zmq.md), [Amazon SQS](docs/taskiq/sqs.md), [PostgreSQL](docs/taskiq/postgresql.md), [YDB](docs/taskiq/ydb.md) and [Azure Service Bus](docs/taskiq/service-bus.md).

Add the `taskiq-dishka` extra alongside a broker to inject dependencies during task execution or register methods of a provided service directly. A sending application can share its RabbitMQ producer with the `taskiq-rabbit-dishka` extra. [Dishka in workers](docs/taskiq/dishka.md) · [RabbitMQ producer with Dishka](docs/taskiq/rabbit-dishka.md)

Declare cron and interval schedules on task routers or compose schedules from feature modules. InMemory beat runs tasks locally. Store runtime schedules with `taskiq-redis`, `taskiq-nats`, `taskiq-postgres-schedule` or `taskiq-ydb`. Look up, move, pause and resume persisted schedules by ID. [Scheduler guide](docs/taskiq/schedulers.md)

Build a broker with `app.create_broker()` and run its worker with `papilio-tasks broker run`. For scheduled work, call `app.create_scheduler()` and run it with `papilio-tasks scheduler beat`. [CLI guide](docs/taskiq/cli.md)

Choose InMemory, Redis, NATS Object Store, Amazon S3, PostgreSQL or YDB for results and retrieve saved results by task ID. [Result backend guide](docs/taskiq/results.md)

Log task attempts and declare typed retry policies on supported brokers. Track whether retries were published directly, stored or dispatched by beat. [Middleware guide](docs/taskiq/middlewares.md)

## Powered by

[![Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF?style=flat-square)](https://taskiq-python.github.io/)

[MIT License](LICENSE)
