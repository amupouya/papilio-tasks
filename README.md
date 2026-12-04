<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.webp">
    <img src="assets/logo-light.webp" width="600" alt="Papilio Tasks logo">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>Background jobs and schedules for modular Python applications.</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="GitHub Actions CI status" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?event=push"></a>
    <a href="CHANGELOG.md"><img alt="Development version 0.1.0.dev1" src="https://img.shields.io/badge/version-0.1.0.dev1-087CFF?style=flat-square"></a>
    <a href="pyproject.toml"><img alt="Python 3.11+" src="https://img.shields.io/badge/Python-3.11%2B-3776AB?style=flat-square&amp;logo=python&amp;logoColor=white"></a>
    <a href="LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED?style=flat-square"></a>
  </p>
  <p>
    <a href="README.fa.md">فارسی</a> ·
    <a href="docs/README.md">Design</a> ·
    <a href="CONTRIBUTING.md">Contributing</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">Releases</a>
  </p>
</div>

## Project status

Papilio Tasks is in early development. The Taskiq integration supports modular local execution with InMemory and modular RabbitMQ routing through `include_router`. See the [broker quickstart](docs/taskiq/brokers.md) and .

The development package can be built from this checkout. See the [development and release guide](docs/development.md) for verification and packaging.

## Install from a checkout

Install the extra for the broker you use.

| Broker | Command |
| --- | --- |
| In-memory | `python -m pip install '.[taskiq]'` |
| RabbitMQ | `python -m pip install '.[taskiq-rabbit]'` |
| Redis standalone, Cluster and Sentinel | `python -m pip install '.[taskiq-redis]'` |
| NATS Core and JetStream | `python -m pip install '.[taskiq-nats]'` |
| Kafka | `python -m pip install '.[taskiq-kafka]'` |
| ZeroMQ | `python -m pip install '.[taskiq-zmq]'` |
| Amazon SQS (Capo) | `python -m pip install '.[taskiq-sqs]'` |
| Amazon SQS (aiobotocore) | `python -m pip install '.[taskiq-aio-sqs]'` |
| PostgreSQL | `python -m pip install '.[taskiq-postgresql]'` |
| YDB | `python -m pip install '.[taskiq-ydb]'` |
| Azure Service Bus | `python -m pip install '.[taskiq-service-bus]'` |

See the broker guides for [Redis](docs/taskiq/redis.md), [NATS](docs/taskiq/nats.md), [Kafka](docs/taskiq/kafka.md), [ZeroMQ](docs/taskiq/zmq.md), [Amazon SQS](docs/taskiq/sqs.md), [PostgreSQL](docs/taskiq/postgresql.md), [YDB](docs/taskiq/ydb.md) and [Azure Service Bus](docs/taskiq/service-bus.md).

Add the `taskiq-dishka` extra alongside a broker to inject dependencies during task execution or register methods of a provided service directly. A sending application can share its RabbitMQ producer with the `taskiq-rabbit-dishka` extra. [Dishka in workers](docs/taskiq/dishka.md) · [RabbitMQ producer with Dishka](docs/taskiq/rabbit-dishka.md)

Declare cron and interval schedules on supported task routers, including PostgreSQL and YDB, or compose schedules from feature modules. Store runtime schedules with `taskiq-redis`, `taskiq-nats`, `taskiq-postgres-schedule` or `taskiq-ydb`. Look up, move, pause and resume persisted schedules by ID. [Scheduler guide](docs/taskiq/schedulers.md)

Run a configured worker with `papilio-tasks broker run` or a scheduler with `papilio-tasks scheduler beat`. [CLI guide](docs/taskiq/cli.md)

Choose InMemory, Redis, NATS Object Store, Amazon S3, PostgreSQL or YDB for results and retrieve saved results by task ID. [Result backend guide](docs/taskiq/results.md)

Log task attempts and declare typed retry policies on supported brokers. Workers select the retry mode and can persist retries for beat to publish, including on ZeroMQ. [Middleware guide](docs/taskiq/middlewares.md)

## Powered by

[![Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF?style=flat-square)](https://taskiq-python.github.io/)

[MIT License](LICENSE)
