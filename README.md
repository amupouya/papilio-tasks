<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-dark.webp">
    <img src="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-light.webp" width="540" alt="Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>Background jobs, schedules, and events for modular Python applications, powered by Taskiq, FastStream, and Celery.</p>
  <p>Powered by <a href="https://taskiq-python.github.io/">Taskiq</a>, <a href="https://faststream.ag2.ai/">FastStream</a>, and <a href="https://docs.celeryq.dev/">Celery</a></p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md"><img alt="Repository version 4.1.2" src="https://img.shields.io/badge/version-4.1.2-087CFF"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="Published version on PyPI" src="https://img.shields.io/pypi/v/papilio-tasks?color=087CFF"></a>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="CI status on main" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push"></a>
    <a href="https://t.me/papilio_framework"><img alt="Papilio Telegram channel" src="https://img.shields.io/badge/Telegram-Papilio-26A5E4?logo=telegram&amp;logoColor=white"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="Python 3.11–3.14" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/docs/README.md">Documentation</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">Releases</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md">Changelog</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/README.fa.md">فارسی</a>
  </p>
</div>

Keep task definitions and event subscribers in the feature modules that own them. Compose the routers with `app.include_router()` and install the integration your application uses.

## What you can build

| Integration | What you can build |
| --- | --- |
| [**Taskiq**](#run-your-first-task-with-taskiq) | Route background jobs to feature queues, read results, and manage cron or interval jobs with a separate beat process. |
| [**FastStream**](#publish-your-first-event-with-faststream) | Send typed events to independent subscribers, configure native redelivery, and use transactional Outbox and Inbox with PostgreSQL. |
| [**Celery**][celery] | Compose feature queues, run Canvas workflows and recurring tasks, and inspect workers from the Papilio CLI. |

## Run your first task with Taskiq

Install the Taskiq extra in a Python 3.11–3.14 environment. The example registers a feature router and executes the job in the same process, with no external service.

```bash
python -m pip install 'papilio-tasks[taskiq]'
```

Save this as `jobs.py`.

```python
import asyncio

from papilio_tasks.taskiq.brokers.memory import InMemoryApp, InMemoryRouter

billing = InMemoryRouter()


@billing.task
async def total_cents(unit_cents: int, quantity: int) -> int:
    return unit_cents * quantity


app = InMemoryApp()
app.include_router(billing)


async def main() -> None:
    async with app.run() as runner:
        task = runner.task(total_cents)
        job = await task.kiq(unit_cents=125, quantity=3)
        result = await job.wait_result(timeout=5)
        print(result.raise_for_error().return_value)


if __name__ == "__main__":
    asyncio.run(main())
```

```console
$ python jobs.py
375
```

[Run a separate worker][quickstart] · [Manage schedules][schedules] · [Read results][results] · [Configure retry and logging][middlewares] · [Inject dependencies][dishka]

## Publish your first event with FastStream

One order event reaches the billing and notifications subscribers through their own RabbitMQ queues. Install the RabbitMQ and CLI extras for version `4.1.2`. [Install and start RabbitMQ][events-install]

```bash
python -m pip install 'papilio-tasks[faststream-rabbit,faststream-cli]==4.1.2'
```

For a local RabbitMQ instance, run the following command and wait for RabbitMQ to start. Set `RABBITMQ_URL` in both terminals if you use a different instance.

```bash
docker run --rm -d -p 127.0.0.1:5672:5672 rabbitmq:4.4.1-alpine
```

Save this as `orders.py`.

```python
from asyncio import run
from os import getenv

from papilio_tasks.faststream.brokers.rabbit import RabbitApp, RabbitEvent, RabbitRouter

order_placed = RabbitEvent(
    str, name="orders.placed", exchange="demo.orders", routing_key="placed"
)
billing = RabbitRouter(queue="demo.billing")
notifications = RabbitRouter(queue="demo.notifications")


@billing.subscriber(order_placed)
async def invoice(order_id: str) -> None:
    print(f"Invoice created for {order_id}", flush=True)


@notifications.subscriber(order_placed)
async def notify(order_id: str) -> None:
    print(f"Notification sent for {order_id}", flush=True)


app = RabbitApp(getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"))
app.include_router(billing)
app.include_router(notifications)


async def publish_order() -> None:
    async with app.producer() as producer:
        await producer.publish(order_placed, "ORD-42")


if __name__ == "__main__":
    run(publish_order())
```

Start the worker in one terminal.

```bash
papilio-faststream worker run orders:app
```

After the worker starts, publish from another terminal.

```bash
python orders.py
```

The worker prints both messages. Their order can vary.

```text
Invoice created for ORD-42
Notification sent for ORD-42
```

[Split the features into modules and add Dishka][events] · [Configure native retry][event-retry] · [Add Outbox and Inbox][event-reliability]

## Choose a broker

Taskiq supports local in-memory execution and transports such as RabbitMQ, Redis, NATS, Kafka, PostgreSQL, and Amazon SQS. FastStream supports RabbitMQ, Redis, NATS, MQTT, and Kafka through AIOKafka or Confluent. Celery supports RabbitMQ, Redis Lists, Amazon SQS, PostgreSQL PGMQ, and other Kombu transports. [Installation and supported extras][install] · [Celery brokers][celery-brokers]

## Papilio ecosystem

| Project | Use it for |
| --- | --- |
| [Papilio API](https://github.com/amupouya/papilio-api) | HTTP APIs, controllers, validation, and responses for FastAPI and Litestar. |
| [Papilio DB](https://github.com/amupouya/papilio-db) | Relational database access, repositories, migrations, and scoped sessions. |
| [Papilio Tools](https://github.com/amupouya/papilio-tools) | File I/O, settings, localization, and caching. |

[Release announcements on Telegram](https://t.me/papilio_framework)

## License

Papilio Tasks is distributed under the [MIT License][license].

[Changelog][changelog] · [Contributing][contributing] · [Report an issue][issues]

[quickstart]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/quickstart.md
[events]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md
[celery]: https://github.com/amupouya/papilio-tasks/blob/main/docs/celery/quickstart.md
[celery-brokers]: https://github.com/amupouya/papilio-tasks/blob/main/docs/celery/quickstart.md#choose-a-broker-and-result-backend
[events-install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md#install-and-start-rabbitmq
[event-retry]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/retry.md
[event-reliability]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/reliability.md
[install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/installation.md
[schedules]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/schedulers.md
[results]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/results.md
[middlewares]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/middlewares.md
[dishka]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/dishka.md
[changelog]: https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md
[contributing]: https://github.com/amupouya/papilio-tasks/blob/main/CONTRIBUTING.md
[issues]: https://github.com/amupouya/papilio-tasks/issues
[license]: https://github.com/amupouya/papilio-tasks/blob/main/LICENSE
