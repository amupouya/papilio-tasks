<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-dark.webp">
    <img src="https://raw.githubusercontent.com/amupouya/papilio-tasks/main/assets/logo-light.webp" width="540" alt="Papilio Tasks">
  </picture>
  <h1>Papilio Tasks</h1>
  <p>Background jobs, schedules, and events for modular Python applications.</p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md#400"><img alt="Repository version 4.0.0" src="https://img.shields.io/badge/version-4.0.0-087CFF"></a>
    <a href="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml"><img alt="CI status on main" src="https://github.com/amupouya/papilio-tasks/actions/workflows/ci.yml/badge.svg?branch=main&amp;event=push"></a>
    <a href="https://pypi.org/project/papilio-tasks/"><img alt="Python 3.11–3.14" src="https://img.shields.io/badge/Python-3.11%E2%80%933.14-3776AB?logo=python&amp;logoColor=white"></a>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/LICENSE"><img alt="MIT license" src="https://img.shields.io/badge/license-MIT-7C3AED"></a>
  </p>
  <p>
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/docs/README.md">Documentation</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/releases">Releases</a> ·
    <a href="https://github.com/amupouya/papilio-tasks/blob/main/README.fa.md">فارسی</a>
  </p>
</div>

Keep each feature’s tasks and event subscribers in its own router. Use `app.include_router()` to compose Taskiq workers and schedulers or FastStream event consumers.

## What you can build

| Capability | How it works |
| --- | --- |
| **Modular task routing** | Give a feature its own queue or exchange and override the destination for an individual task. A worker can consume one queue or several. [RabbitMQ routing][routing] |
| **Publishing and workers** | Reuse `app.producer()` across sends. Export `app.create_broker()` and run the worker with `papilio-tasks broker run`. [Worker tutorial][quickstart] |
| **Scheduling and beat** | Set `Cron` or `Interval` on a task and run `app.create_scheduler()` with `papilio-tasks scheduler beat`. Add, pause, resume, and reschedule persisted jobs by ID. [Scheduling guide][schedules] |
| **Results, retries, and logs** | Read results by task ID, retry selected exceptions, and log each attempt. [Results guide][results] · [Middleware guide][middlewares] |
| **Dishka dependencies** | Inject services into worker tasks or let Dishka manage a shared producer. [Worker dependencies][dishka] · [Producer provider][producer] |
| **Modular events** | Publish an event to independent feature subscribers, run the app with `papilio-faststream worker run`, and use Outbox and Inbox for database writes. [FastStream tutorial][events] |

## Run your first task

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

## Choose a broker

The same composition pattern works with transports such as RabbitMQ, Redis, NATS, Kafka, PostgreSQL, and Amazon SQS. [Installation and all supported brokers][install]

## Powered by

[![Powered by Taskiq](https://img.shields.io/badge/Taskiq-background%20jobs-087CFF)](https://taskiq-python.github.io/)
[![Powered by FastStream](https://img.shields.io/badge/FastStream-event%20consumers-087CFF)](https://faststream.ag2.ai/)

[Changelog][changelog] · [Contributing][contributing] · [Report an issue][issues] · [MIT License][license]

[routing]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/brokers.md#compose-a-modular-rabbitmq-worker
[producer]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/rabbit-dishka.md
[quickstart]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/quickstart.md
[events]: https://github.com/amupouya/papilio-tasks/blob/main/docs/faststream/quickstart.md
[install]: https://github.com/amupouya/papilio-tasks/blob/main/docs/installation.md
[schedules]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/schedulers.md
[results]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/results.md
[middlewares]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/middlewares.md
[dishka]: https://github.com/amupouya/papilio-tasks/blob/main/docs/taskiq/dishka.md
[changelog]: https://github.com/amupouya/papilio-tasks/blob/main/CHANGELOG.md
[contributing]: https://github.com/amupouya/papilio-tasks/blob/main/CONTRIBUTING.md
[issues]: https://github.com/amupouya/papilio-tasks/issues
[license]: https://github.com/amupouya/papilio-tasks/blob/main/LICENSE
