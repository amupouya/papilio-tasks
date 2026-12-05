# Schedule Celery tasks with Beat

Declare schedules with the feature tasks they trigger. Include the feature routers in the application and run one Beat process for the application's schedule. Workers consume the queues and execute the tasks. Use the same `jobs:app` target for the worker and Beat. [Celery periodic tasks](https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html)

## Declare an interval, cron, or solar schedule

- Pass seconds directly to `schedule=` when the task takes no arguments.
- Use `Periodic(schedule, args=..., kwargs=..., options=..., name=...)` to pass task inputs, native send options, or an explicit Beat entry name. The task name is the default entry name.
- Import `crontab` from `papilio_tasks.celery.schedules` for calendar schedules. Set the application's `timezone` when the schedule must follow a particular time zone.
- Install `celery-solar` and import `solar` from the same package for schedules such as sunrise or sunset.

The [quickstart reporting task](quickstart.md#declare-tasks-in-the-feature-modules) uses `Periodic(5, args=("daily",))`. To dispatch it every day at 09:00 in the application's time zone, replace its schedule with this declaration.

```python
from papilio_tasks.celery.schedules import Periodic, crontab

daily_refresh = Periodic(crontab(hour=9, minute=0), args=("daily",))
```

Use `@router.task(schedule=daily_refresh)` on `refresh`. Set the time zone in `jobs.py` with `app.conf.timezone = "Asia/Tehran"`. Start Beat with the following command and keep the reporting worker running.

```bash
papilio-celery scheduler beat jobs:app --loglevel=INFO
```

The default scheduler keeps its state in a local file. Run Beat with `--schedule=/path/to/beat-schedule` when the process needs a specific writable location. [Celery Beat scheduler configuration](https://docs.celeryq.dev/en/stable/userguide/periodic-tasks.html#starting-the-scheduler)

## Read and change a RedBeat schedule

In the quickstart environment, install RedBeat.

```bash
python -m pip install 'papilio-tasks[celery-redbeat]'
```

Add the RedBeat connection settings in `jobs.py`. The example uses its existing Redis service and a distinct prefix for this application's schedules.

```python
app.conf.update(
    redbeat_redis_url=redis_url,
    redbeat_key_prefix="papilio-reporting:",
)
```

Keep the quickstart interval declaration for this exercise. Stop the previous Beat process and start its replacement with RedBeat. Keep the worker running.

```bash
papilio-celery scheduler beat jobs:app --scheduler redbeat.RedBeatScheduler --loglevel=INFO
```

After Beat has loaded the schedule, run these operations from a separate Python process with the same app configuration.

```python
from papilio_tasks.celery.schedules.redbeat import RedBeatStore

from jobs import app

store = RedBeatStore(app)
entry = store.get("reporting.refresh")
print(entry.enabled)

store.pause("reporting.refresh")
store.reschedule("reporting.refresh", 30)
entry = store.resume("reporting.refresh")
print(entry.schedule)
```

The entry is enabled again with a 30-second interval. Rescheduling preserves its last-run time. RedBeat reapplies static configuration when Beat starts, so update the module's declaration as well when the new schedule must survive a restart as the deployment default.
