# Run and inspect Celery processes

Install `celery-cli` and the [broker extra](quickstart.md#choose-a-broker-and-result-backend). The `module:app` target selects the configured Celery application. Run commands with the application's directory on the Python import path and its service settings in the environment.

## Start the worker and Beat

Use the [quickstart](quickstart.md) application or your own `jobs:app`.

```bash
papilio-celery worker run jobs:app -Q billing,reporting --loglevel=INFO
papilio-celery scheduler beat jobs:app --loglevel=INFO
```

Run the commands in separate terminals or under separate process supervisors. `-Q` selects the worker's queues. Use `--concurrency` to adjust the worker pool size and `--pool=solo` for single-process local execution. Install `celery-gevent` and pass `--pool=gevent` to use Celery's native gevent pool. The worker shows the shared Papilio CLI startup panel in an interactive terminal and emits Celery's own lifecycle and task logs. Set `NO_COLOR=1` for plain output.

## Use native Celery commands

Pass the Celery arguments after `papilio-celery native`. Put global options such as `-A` before the native subcommand.

```bash
papilio-celery native -A jobs:app inspect registered --json
papilio-celery native -A jobs:app inspect active_queues --json
papilio-celery native -A jobs:app result TASK_ID
```

Remote inspection requires a broker that supports worker control, such as RabbitMQ or Redis. To monitor task events, start the worker with `-E` and run `papilio-celery native -A jobs:app events --dump` in another terminal. Use `--destination` on inspection commands to query a named worker. [Celery CLI reference](https://docs.celeryq.dev/en/stable/reference/cli.html) · [Broker support matrix](https://docs.celeryq.dev/en/stable/getting-started/backends-and-brokers/index.html)

## Troubleshoot a delivery

- For an import error, check the `module:app` target, the active Python environment, and the installed broker extra.
- For an unregistered task, compare the sender's task name with `inspect registered` on the worker. Include the feature router in startup and restart existing workers after changing registrations.
- For a queued task, compare its destination with `inspect active_queues` and the worker's `-Q` argument. Check the broker URL in both processes.
- For a result timeout, check the configured result backend and whether the worker logged task completion. Use a sufficient `get(timeout=...)` for the expected runtime.
- For a missing periodic delivery, check Beat's `Sending due task` logs, the configured time zone and the worker's target queue. Run one Beat per set of schedules.
