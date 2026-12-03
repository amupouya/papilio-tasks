# Taskiq CLI

The `papilio-tasks` command ships with the base package. Run `papilio-tasks --help` or `papilio-tasks --version` to see the commands and installed version. To run a worker or scheduler, install the extra for your broker.

## Run a worker and a scheduler

The [Redis scheduler example](schedulers.md#compose-schedules) defines the targets below. Start Redis and run these commands from the example's application directory in separate terminals.

```bash
python -m pip install '.[taskiq-redis]'
papilio-tasks broker run runtime:worker --workers 2
papilio-tasks scheduler beat runtime:scheduler --update-interval 10
```

Each command accepts a target in `module:object` form. Export a configured broker or scheduler instance, or a zero-argument function that returns one. Use `--app-dir` to load the application from another directory. Taskiq runs the worker in child processes. Each child loads its own broker and starts consuming tasks. Run one scheduler beat per set of schedules unless the deployment coordinates dispatch across replicas.

## Configure execution and shutdown

```bash
papilio-tasks broker run --help
papilio-tasks scheduler beat --help
```

The commands accept the native Taskiq options. For workers, `--workers` sets the number of child processes, `--max-async-tasks` limits asynchronous tasks and `--max-prefetch` sets how many deliveries may wait beyond that limit. Use `--max-fails 1` to exit on the first child failure. Use `--wait-tasks-timeout` and `--shutdown-timeout` to bound the worker's shutdown waits.

For the scheduler, `--update-interval` sets how often it refreshes schedule sources and `--loop-interval` sets how often it checks for due tasks. Use `--send-timeout` to bound an individual dispatch. You can pass task modules explicitly after the target, or opt in to Taskiq's filesystem discovery with `--fs-discover`.

On POSIX, send `SIGTERM` or press Ctrl+C to stop the processes. The worker uses Taskiq's child-process shutdown. The beat stops the Taskiq scheduler and runs its broker and schedule-source shutdown hooks. [Taskiq CLI options](https://taskiq-python.github.io/guide/cli.html)
