from collections.abc import Callable, Mapping
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import cast

from pydantic import BaseModel
from taskiq import AsyncBroker, ScheduledTask
from taskiq.decor import AsyncTaskiqDecoratedTask

from ..._tools.wire import validate_wire_arguments
from ._triggers import Cron, Interval, Trigger


def resolve_task(
    broker: AsyncBroker, handler: Callable[..., object]
) -> AsyncTaskiqDecoratedTask[..., object]:
    if isinstance(handler, AsyncTaskiqDecoratedTask):
        if broker.find_task(handler.task_name) is handler and handler.broker is broker:
            return cast("AsyncTaskiqDecoratedTask[..., object]", handler)
        raise ValueError(f"Task {handler!r} is not registered with this scheduler.")

    original = unwrap(handler)
    matches = [
        candidate
        for candidate in broker.get_all_tasks().values()
        if candidate.broker is broker and unwrap(candidate.original_func) is original
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Task {handler!r} must have exactly one registration with this scheduler."
        )
    return matches[0]


def task_labels(task: AsyncTaskiqDecoratedTask[..., object]) -> dict[str, object]:
    return {key: value for key, value in task.labels.items() if key != "schedule"}


def _wire_argument(value: object) -> object:
    # Match Taskiq's public kicker argument format for persisted records.
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if is_dataclass(value):
        if isinstance(value, type):
            raise ValueError(f"Cannot serialize dataclass type {value!r}.")
        return asdict(value)
    return value


def schedule_record(
    task: AsyncTaskiqDecoratedTask[..., object],
    trigger: Trigger,
    schedule_id: str,
    args: tuple[object, ...],
    kwargs: Mapping[str, object],
) -> ScheduledTask:
    validate_wire_arguments(task.original_func, args, kwargs)
    cron: str | None = None
    offset: str | timedelta | None = None
    interval: int | timedelta | None = None
    at: datetime | None = None
    if isinstance(trigger, Cron):
        if len(trigger.expression.split()) != 5:
            raise ValueError("A cron expression must have five fields.")
        cron, offset = trigger.expression, trigger.offset
    elif isinstance(trigger, Interval):
        interval = trigger.seconds
    else:
        time = trigger.time
        at = (
            time.replace(tzinfo=UTC)
            if time.utcoffset() is None
            else time.astimezone(UTC)
        )
    return ScheduledTask(
        task_name=task.task_name,
        labels=task_labels(task),
        schedule_id=schedule_id,
        args=[_wire_argument(arg) for arg in args],
        kwargs={key: _wire_argument(value) for key, value in kwargs.items()},
        cron=cron,
        cron_offset=offset,
        time=at,
        interval=interval,
    )
