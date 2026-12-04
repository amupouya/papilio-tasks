# Taskiq CLI

The `papilio-tasks` command ships with the base package. Run `papilio-tasks --help` or `papilio-tasks --version` to see the commands and installed version. To run a worker or scheduler, install the extra for your broker.

Worker and beat startup show a compact panel with the installed version, process role and import target once on the parent terminal. Redirected output contains the runtime logs. Set `NO_COLOR=1` for an unstyled ASCII panel.

Interactive runs mark native Taskiq messages with a colored severity rail and render failed-task tracebacks with Rich. `--log-level` controls verbosity. Redirecting stderr, setting `NO_COLOR=1` or passing a custom worker `--log-format` keeps plain logs. Use `--no-configure-logging` when your application configures its own logging.

Run the [Redis worker example](redis.md) in a terminal to see the startup, task execution and shutdown messages. The worker uses the broker and task declarations from the example as they are.

Attach [`TaskLoggingMiddleware`](middlewares.md#log-task-attempts) to the broker that executes your tasks for a completion line with the task name, outcome, duration and ID. A beat using a shared broker logs dispatch and the worker logs execution. InMemory beat can do both in one process. [Try it locally](brokers.md#schedule-and-retry-local-tasks)

## Run a worker and a scheduler

The [Redis scheduler example](schedulers.md#compose-schedules) defines the targets below. Install the Redis extra from the published package.

```bash
python -m pip install 'papilio-tasks[taskiq-redis]'
```

Start Redis, then run each command in its own activated terminal from the example's application directory.

```bash
papilio-tasks broker run billing_jobs:broker --workers 2
papilio-tasks scheduler beat billing_jobs:scheduler --update-interval 10
```

Each command accepts a target in `module:object` form. Export a configured broker or scheduler instance, or a zero-argument function that returns one. Use `--app-dir` to load the application from another directory. Taskiq runs the worker in child processes. Each child loads its own broker and starts consuming tasks. Run one scheduler beat per set of schedules unless the deployment coordinates dispatch across replicas.

## Load task modules

For Papilio routers, import the feature modules and call `app.include_router()` in the composition module before constructing the broker or scheduler. A feature module can live anywhere on the application's Python import path. Importing it creates its router declarations; including the router registers those declarations with the application.

For tasks that use native `@broker.task` registration, pass module names after the target to import them during startup. Both worker and beat accept these arguments. Import a module only when its decorators and other module-level code should run in that process. Taskiq logs import errors from these extra modules and continues loading the other modules.

```bash
papilio-tasks broker run my_app.runtime:broker my_app.native_tasks
```

Opt in to Taskiq's filesystem discovery with `--fs-discover`. It searches the command's current working directory for `**/tasks.py` by default. Change the glob with `--tasks-pattern`. Set the working directory to the directory you want scanned. The `--app-dir` option adds a Python import path for the application target. [Taskiq CLI options](https://taskiq-python.github.io/guide/cli.html)

## Configure execution and shutdown

```bash
papilio-tasks broker run --help
papilio-tasks scheduler beat --help
```

The commands accept the native Taskiq options. For workers, `--workers` sets the number of child processes, `--max-async-tasks` limits asynchronous tasks and `--max-prefetch` sets how many deliveries may wait beyond that limit. Use `--max-fails 1` to exit on the first child failure. Use `--wait-tasks-timeout` and `--shutdown-timeout` to bound the worker's shutdown waits.

For the scheduler, `--update-interval` sets how often it refreshes schedule sources and `--loop-interval` sets how often it checks for due tasks. Use `--send-timeout` to bound an individual dispatch.

On POSIX, send `SIGTERM` or press Ctrl+C to stop the processes. The worker uses Taskiq's child-process shutdown. The beat stops the Taskiq scheduler and runs its broker and schedule-source shutdown hooks. [Taskiq CLI options](https://taskiq-python.github.io/guide/cli.html)
