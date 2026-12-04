# Troubleshoot Taskiq jobs

Follow the task from the process that sends it to the process that executes it. Beat adds a sender for scheduled jobs. The result backend stores the outcome after execution.

| Symptom | First check |
| --- | --- |
| The worker or beat fails to start | [Check the CLI target and Python environment](#the-command-cannot-load-the-application) |
| Sending returns a task ID with no execution logged | [Check registration and delivery](#the-worker-does-not-execute-a-task) |
| A result times out or contains an error | [Check execution and result storage](#a-result-is-missing-or-contains-an-error) |
| A scheduled task never runs | [Trace dispatch from beat to the worker](#a-scheduled-task-does-not-run) |

## The command cannot load the application

Run `papilio-tasks --version` in the worker's terminal to check the activated environment. Install the extra for the broker imported by the application. Start the command from the directory containing its Python module or pass `--app-dir` with the import root. A target like `redis_jobs:broker` loads the `broker` object from the `redis_jobs` module.

Run the import directly to see the original exception. This example uses the target from the [Redis tutorial](quickstart.md#compose-the-application).

```bash
python -c 'from redis_jobs import broker; print(type(broker).__name__)'
```

If the import succeeds, look for a service connection error in the worker or beat log. Confirm that the broker URL and credentials work from that process. [CLI reference](cli.md)

## The worker does not execute a task

1. Check that the sending process and worker use the same service and routing destination. Compare queue names, exchange and routing keys, subjects, topics, or channels as appropriate. For Redis, also compare the database index.
2. Confirm that `include_router()` runs before `create_broker()` in the module loaded by the worker. Use an explicit `name=` when separately importing and directly executing the same task module. Keep sender and worker on matching task names and compatible parameter types.
3. Check that the worker consumes the destination selected by the task. A task-level destination may override the router default. Consult your [transport guide](../installation.md#choose-a-transport) for how a worker selects queues or subscriptions.

For an in-process test, [run InMemory](quickstart.md#run-a-task-in-memory) with the sender and task in the same Python process.

## A result is missing or contains an error

If `wait_result()` times out, check the worker log for execution first. A timeout limits how long the sender waits. The executing task can still finish after that timeout. Check that the worker writes to the same result backend, database, and key prefix that the reader uses. For result stores with expiry or consume-on-read, make sure the result is still available.

Use `result.raise_for_error()` to surface the task's stored exception. Add [task logging middleware](middlewares.md#log-task-attempts) to correlate attempts and outcomes by task ID. [Result backend guide](results.md#readiness-failure-and-retention)

## A scheduled task does not run

Check the beat log for dispatch and the worker log for execution. For inline schedules, include the feature router before constructing the scheduler. For persisted schedules, connect beat to the same schedule source the application writes to and allow for the source refresh interval. Check the schedule's status, next eligible time and timezone. Run one beat per set of schedules unless dispatch is coordinated across instances.

[Scheduler guide](schedulers.md) · [Worker and beat commands](cli.md#run-a-worker-and-a-scheduler)
